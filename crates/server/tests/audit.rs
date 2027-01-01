//! The record of who did what, asked of real servers: a row for each change that a caller made, and for nothing else.
#![allow(clippy::unwrap_used, clippy::panic)]

mod cluster;

use std::time::Duration;

use ostro_proto::console;
use ostro_proto::v2::{self as proto, AuditRow, GetAuditRequest};
use serde_json::{Value as Json, json};
use tokio::time::{Instant, sleep, timeout};
use tonic::Code;

use crate::cluster::{
    Cluster, FakeAgent, PERSON, SERVER_NAME, Tokens, app, browser, client, command, done, flow, from, put_flow,
    refused, trigger,
};

/// One page of the record, as `token` is given it by this server.
async fn page(cluster: &Cluster, server: usize, token: &str, asked: GetAuditRequest) -> proto::Audit {
    client(&cluster.addresses()[server]).get_audit(from(token, asked)).await.unwrap().into_inner()
}

/// All of the record in the order of the commits. That of the answer is by time, and a role's is of another clock.
async fn rows(cluster: &Cluster, server: usize, token: &str) -> Vec<AuditRow> {
    let all = page(cluster, server, token, GetAuditRequest { limit: Some(1_000), ..Default::default() }).await;
    assert!(!all.more);
    let mut rows = all.rows;
    rows.sort_by_key(|row| row.id);
    rows
}

/// Of a row, what was done: the call, what to, and the details.
fn what(row: &AuditRow) -> (&str, &str, Json) {
    (&row.action, &row.target, serde_json::from_str(&row.details_json).unwrap())
}

/// Waits until both tables have a day for today and each of the 7 after it.
async fn days_ahead(cluster: &Cluster) {
    let days = "select count(*) from generate_series(current_date, current_date + 7, interval '1 day') day
                where to_regclass('fact_' || to_char(day, 'YYYYMMDD')) is not null
                  and to_regclass('audit_' || to_char(day, 'YYYYMMDD')) is not null";
    let deadline = Instant::now() + Duration::from_secs(10);
    while cluster.count(days).await < 8 {
        assert!(Instant::now() < deadline, "the days ahead were never made");
        sleep(Duration::from_millis(50)).await;
    }
}

/// Every call that changes something, made twice by the same person: by what it says the second time nothing is
/// changed, but for an agent that is gone.
#[tokio::test(flavor = "multi_thread")]
async fn each_change_by_a_caller_leaves_one_row_and_what_changes_nothing_leaves_none() {
    let tokens = Tokens::with("audit_each", &[("alice", &["data-eng", "ops"]), ("bob", &["watchers"])]);
    let Some(cluster) = tokens.cluster("audit_each", &[]).await else { return };
    let alice = tokens.of("alice");
    let file = cluster.directory.join("f.json");
    std::fs::write(&file, flow("f", &[("a", &[])], None)).unwrap();
    done(&cluster, alice, &["put-flow", file.to_str().unwrap()]).await;
    let good = |arguments: &[&str]| {
        let (succeeded, said) = command(&cluster, &[("OSTRO_TOKEN", alice)], arguments);
        assert!(succeeded, "{arguments:?}: {said}");
        said
    };
    good(&["put-flow", file.to_str().unwrap()]);
    for twice in [
        &["enable-feature", "schedule-pause"][..],
        &["pause", "f"],
        &["resume", "f"],
        &["set-limit", "warehouse", "3"],
        &["agent-gone", "nobody-knows-it"],
        &["put-role", "nightly", "run", "read"],
        &["grant", "group:watchers", "nightly"],
        &["put-role", "nightly", "read"],
        &["revoke", "group:watchers", "nightly"],
        &["delete-role", "nightly"],
        &["grant", "group:watchers", "viewer"],
    ] {
        good(twice);
        good(twice);
    }
    let created = good(&["trigger", "f", "by hand", r#"{"password": "do-not-record-me"}"#]);
    let run = created.strip_suffix("\tcreated\n").unwrap();
    assert_eq!(good(&["trigger", "f", "by hand"]), format!("{run}\texisted\n"));
    good(&["cancel", run]);
    for _ in 0..2 {
        good(&["deactivate", "f"]);
    }

    // What the core refuses, and the store, and what a permission is missing for.
    let wrong = |name: &str, arguments: &[&str]| {
        let (succeeded, said) = command(&cluster, &[("OSTRO_TOKEN", tokens.of(name))], arguments);
        assert!(!succeeded, "{arguments:?}: {said}");
    };
    wrong("alice", &["trigger", "f", "of a flow that is not active"]);
    wrong("alice", &["cancel", run]); // it has ended
    wrong("alice", &["pause", "g"]);
    wrong("alice", &["enable-feature", "nobody-knows-it"]);
    wrong("alice", &["grant", "group:watchers", "nobody-made-it"]);
    wrong("bob", &["set-limit", "warehouse", "4"]);
    wrong("bob", &["grant", "group:watchers", "admin"]);

    let (leader, epoch) = cluster.lease().await.unwrap();
    let there = rows(&cluster, leader, alice).await;
    let run_target = format!("run:{run}");
    let role = |role: &str| json!({"role": role});
    assert_eq!(
        there.iter().map(what).collect::<Vec<_>>(),
        [
            ("PutFlow", "f", json!({"version": "v1"})),
            ("EnableFeature", "schedule-pause", json!({})),
            ("SetPaused", "f", json!({"paused": true})),
            ("SetPaused", "f", json!({"paused": false})),
            ("SetLimit", "warehouse", json!({"capacity": 3})),
            ("AgentGone", "nobody-knows-it", json!({})),
            ("AgentGone", "nobody-knows-it", json!({})),
            ("PutRole", "nightly", json!({"before": null, "after": ["read", "run"], "grants": 0})),
            ("Grant", "group:watchers", role("nightly")),
            ("PutRole", "nightly", json!({"before": ["read", "run"], "after": ["read"], "grants": 1})),
            ("Revoke", "group:watchers", role("nightly")),
            ("DeleteRole", "nightly", json!({"before": ["read"]})),
            ("Grant", "group:watchers", role("viewer")),
            ("Trigger", &run_target, json!({"flow": "f", "key": "by hand", "run": run.parse::<i64>().unwrap()})),
            ("Cancel", &run_target, json!({})),
            ("Deactivate", "f", json!({})),
        ]
    );
    for row in &there {
        assert_eq!((&*row.actor, &*row.proven, &*row.via, row.epoch), ("alice", "token", "", epoch), "{row:?}");
        assert_eq!(row.groups, ["data-eng", "ops"]);
    }
    // In the very transaction of the fact, and at its time.
    for (fact, row) in [("flow_activated", "PutFlow"), ("run_created", "Trigger"), ("run_cancelling", "Cancel")] {
        let sql = "select count(*) from fact f join audit a on a.xmin = f.xmin and a.at = f.at
                   where f.kind = $1 and a.action = $2";
        let together: i64 = sqlx::query_scalar(sql).bind(fact).bind(row).fetch_one(&cluster.db).await.unwrap();
        assert_eq!(together, 1, "{row}");
    }
    // A leader makes the days ahead of both tables as its term begins, beside its work.
    days_ahead(&cluster).await;
    assert_eq!(cluster.count("select count(*) from audit where audit::text like '%do-not-record-me%'").await, 0);
    tokens.unsaid(&cluster);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_change_through_a_standbys_console_names_the_person_and_the_server_that_passed_it_on() {
    let app = app("audit_via");
    let tokens = Tokens::new("audit_via");
    let Some(cluster) = tokens.cluster("audit_via", &[("OSTRO_CONSOLE_DIR", app.to_str().unwrap())]).await else {
        return;
    };
    let person = tokens.of(PERSON);
    let file = cluster.directory.join("f.json");
    std::fs::write(&file, flow("f", &[("a", &[])], None)).unwrap();
    done(&cluster, tokens.of("publisher"), &["put-flow", file.to_str().unwrap()]).await;
    done(&cluster, tokens.of("publisher"), &["enable-feature", "schedule-pause"]).await;
    cluster.up(person).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let standby = (leader + 1) % 3;
    for server in [standby, leader] {
        let mut browser = browser(&cluster.consoles()[server], false);
        let pause = console::SetPausedRequest { flow: "f".into(), paused: server == standby };
        let trigger = console::TriggerRequest { flow: "f".into(), key: format!("at {server}"), ..Default::default() };
        // A console may come up after the port that `up` asks.
        let deadline = Instant::now() + Duration::from_secs(60);
        while let Err(early) = browser.set_paused(from(person, pause.clone())).await {
            assert!(Instant::now() < deadline, "{early}");
            sleep(Duration::from_millis(50)).await;
        }
        let run = browser.trigger(from(person, trigger)).await.unwrap().into_inner().run;
        browser.cancel(from(person, console::CancelRequest { run })).await.unwrap();
    }
    // A standby answers for itself.
    let there = rows(&cluster, standby, person).await;
    let told: Vec<_> = there.iter().map(|row| (&*row.actor, &*row.proven, &*row.via, &*row.action)).collect();
    let at = |via| ["SetPaused", "Trigger", "Cancel"].map(|action| (PERSON, "token", via, action));
    let published = ["PutFlow", "EnableFeature"].map(|action| ("publisher", "token", "", action));
    assert_eq!(told, [&published[..], &at(SERVER_NAME), &at("")].concat());
    assert!(there.iter().all(|row| row.groups == ["data-eng"]), "{there:?}");
    std::fs::remove_dir_all(&app).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_asks_nobody_records_no_name_and_a_schedule_leaves_no_row() {
    let Some(cluster) = Cluster::start("audit_nobody", &[]).await else { return };
    let addresses = cluster.addresses();
    let mut ir: Json = serde_json::from_str(&flow("f", &[("a", &[])], None)).unwrap();
    ir["schedule"] = json!({"kind": "every", "ms": 1000, "anchor": 0, "interval": false});
    ir["catch_up"] = json!({"all": {"window_ms": 3_600_000}});
    put_flow(&addresses, ir.to_string()).await;
    let deadline = Instant::now() + Duration::from_secs(60);
    while cluster.count("select count(*) from fact where kind = 'fired'").await < 2 {
        assert!(Instant::now() < deadline, "the schedule made no run");
        sleep(Duration::from_millis(50)).await;
    }
    let run = trigger(&addresses, "f", "by hand").await.run;
    assert!(cluster.count("select count(*) from run_key").await >= 3);
    // A run whose agent does not answer is still being cancelled when it is cancelled again.
    put_flow(&addresses, flow("g", &[("a", &[])], None)).await;
    let mut agent = FakeAgent::attach(&addresses, "w1", 1_000).await;
    let held = trigger(&addresses, "g", "held").await.run;
    let assigned = |message: &proto::ToAgent| match &message.message {
        Some(proto::to_agent::Message::Assign(assign)) => assign.token.unwrap().run == held,
        _ => false,
    };
    while !agent.next(Duration::from_secs(10)).await.as_ref().is_some_and(assigned) {}
    let (leader, _) = cluster.lease().await.unwrap();
    let mut asked = client(&addresses[leader]);
    for _ in 0..2 {
        asked.cancel(proto::CancelRequest { run: held }).await.unwrap();
    }
    asked.agent_gone(proto::AgentGoneRequest { agent: "w1".into() }).await.unwrap();
    let there = rows(&cluster, leader, "not looked at").await;
    let (run, held) = (format!("run:{run}"), format!("run:{held}"));
    let wanted = [
        ("PutFlow", "f"),
        ("Trigger", &*run),
        ("PutFlow", "g"),
        ("Trigger", &*held),
        ("Cancel", &*held),
        ("AgentGone", "w1"),
    ];
    assert_eq!(there.iter().map(|row| (&*row.action, &*row.target)).collect::<Vec<_>>(), wanted);
    // The row of an agent that held something is committed with what follows from it.
    let together = "select count(*) from fact f join audit a on a.xmin = f.xmin and a.at = f.at
                    where f.kind = 'task_cancelled' and a.action = 'AgentGone'";
    assert_eq!(cluster.count(together).await, 1);
    for row in &there {
        assert_eq!((&*row.actor, &*row.proven, &*row.via), ("", "", ""));
        assert!(row.groups.is_empty());
    }
}

/// An agent that is connected and holds nothing leaves no trace in the journal, and the word of who said it is gone
/// does in the record. The caller hears that it is done only once the row is there.
#[tokio::test(flavor = "multi_thread")]
async fn an_idle_agent_that_is_gone_leaves_a_row_without_a_fact() {
    let tokens = Tokens::with("audit_idle", &[("alice", &["data-eng"])]);
    let Some(cluster) = tokens.cluster("audit_idle", &[]).await else { return };
    let alice = tokens.of("alice");
    done(&cluster, alice, &["set-limit", "waits for a leader", "1"]).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let address = cluster.addresses()[leader].clone();
    let up = proto::Up { agent: "w1".into(), pool: "p".into(), capacity: 1, ..Default::default() };
    let (to_core, messages) = tokio::sync::mpsc::channel(1);
    to_core.send(proto::FromAgent { message: Some(proto::from_agent::Message::Up(up)) }).await.unwrap();
    let stream = tokio_stream::wrappers::ReceiverStream::new(messages);
    let _link = client(&address).attach(from(tokens.of("agents"), stream)).await.unwrap();
    let agents = async || {
        let asked = from(alice, proto::GetAgentsRequest {});
        client(&address).get_agents(asked).await.unwrap().into_inner().agents.len()
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while agents().await == 0 {
        assert!(Instant::now() < deadline, "the agent never came");
        sleep(Duration::from_millis(10)).await;
    }
    let before = cluster.last_seq().await;

    // While the database refuses the row, for less long than the lease: the same batch is tried again.
    let refuse = "create function refuse() returns trigger language plpgsql as $$
                  begin raise exception 'refused for the test'; end $$;
                  create trigger refuse before insert on audit for each row execute function refuse()";
    sqlx::raw_sql(refuse).execute(&cluster.db).await.unwrap();
    let mut asked = client(&address);
    let mut gone = Box::pin(asked.agent_gone(from(alice, proto::AgentGoneRequest { agent: "w1".into() })));
    let early = timeout(Duration::from_millis(500), &mut gone).await;
    assert!(early.is_err(), "told before it was recorded: {early:?}");
    // Dropping the trigger instead would lock the table and its partitions in another order than the batches do.
    let accept = "create or replace function refuse() returns trigger language plpgsql as $$ begin return new; end $$";
    sqlx::raw_sql(accept).execute(&cluster.db).await.unwrap();
    gone.await.unwrap();

    assert_eq!((agents().await, cluster.last_seq().await), (0, before));
    let there = rows(&cluster, leader, alice).await;
    let last = there.last().unwrap();
    assert_eq!((&*last.actor, what(last)), ("alice", ("AgentGone", "w1", json!({}))));
    assert_eq!(there.len(), 2);
}

/// The next leader's rows come after those of the one before, and every server reads them all.
#[tokio::test(flavor = "multi_thread")]
async fn the_next_leaders_rows_follow_the_last_ones() {
    let tokens = Tokens::with("audit_next", &[("alice", &["data-eng"])]);
    let Some(mut cluster) = tokens.cluster("audit_next", &[]).await else { return };
    let alice = tokens.of("alice").to_owned();
    for capacity in ["1", "2", "3"] {
        done(&cluster, &alice, &["set-limit", "l", capacity]).await;
    }
    let (first, epoch) = cluster.lease().await.unwrap();
    cluster.servers[first].kill();
    let (second, next) = cluster.leader(epoch).await;
    for capacity in ["4", "5"] {
        done(&cluster, &alice, &["set-limit", "l", capacity]).await;
    }
    let other = (0..3).find(|server| ![first, second].contains(server)).unwrap();
    for server in [second, other] {
        let there = rows(&cluster, server, &alice).await;
        let told: Vec<_> = there.iter().map(|row| (row.epoch, what(row).2["capacity"].as_i64().unwrap())).collect();
        assert_eq!(told, [(epoch, 1), (epoch, 2), (epoch, 3), (next, 4), (next, 5)]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_command_prints_the_record_by_filters_and_pages_and_only_an_administrator_reads_it() {
    let tokens = Tokens::with("audit_line", &[("alice", &["data-eng"]), ("bob", &["watchers"]), ("eve\tx", &["ops"])]);
    let Some(cluster) = tokens.cluster("audit_line", &[]).await else { return };
    let alice = tokens.of("alice");
    done(&cluster, alice, &["grant", "group:watchers", "operator"]).await;
    done(&cluster, alice, &["grant", "user:token:eve\u{e9}", "viewer"]).await;
    done(&cluster, tokens.of("bob"), &["set-limit", "warehouse", "3"]).await;
    done(&cluster, tokens.of("bob"), &["set-limit", "two\nlines\u{2028}or\u{2029}more", "3"]).await;
    let audit = |filters: &[&str]| {
        let (succeeded, said) = command(&cluster, &[("OSTRO_TOKEN", alice)], &[&["audit"], filters].concat());
        assert!(succeeded, "{filters:?}: {said}");
        said.lines().map(str::to_owned).collect::<Vec<_>>()
    };
    let all = audit(&[]);
    let fields: Vec<Vec<_>> = all.iter().map(|line| line.split('\t').collect()).collect();
    assert_eq!(
        fields.iter().map(|line| &line[2..]).collect::<Vec<_>>(),
        [
            ["bob", "token", "", "SetLimit", "two\\u{a}lines\\u{2028}or\\u{2029}more", r#"{"capacity":3}"#],
            ["bob", "token", "", "SetLimit", "warehouse", r#"{"capacity":3}"#],
            ["alice", "token", "", "Grant", "user:token:eve\u{e9}", r#"{"role":"viewer"}"#],
            ["alice", "token", "", "Grant", "group:watchers", r#"{"role":"operator"}"#],
        ]
    );
    let id = |line: &[&str]| line[0].parse::<i64>().unwrap();
    assert!(fields.is_sorted_by(|newer, older| id(newer) > id(older)), "{all:?}");
    // 2027-01-31T09:00:00.000Z
    assert!(fields.iter().all(|line| line[1].len() == 24 && line[1].ends_with('Z')), "{all:?}");

    for (filters, wanted) in [
        (&["--actor", "alice"][..], &all[2..]),
        (&["--action", "SetLimit"], &all[..2]),
        (&["--target", "warehouse"], &all[1..2]),
        (&["--target", "ware"], &[]),
        (&["--actor", "bob", "--target", "group:watchers"], &[]),
        (&["--since", fields[1][1]], &all[..2]),
        (&["--since", "2100-01-01T00:00:00+03:00"], &[]),
        (&["--limit", "4"], &all[..]),
    ] {
        assert_eq!(audit(filters), wanted, "{filters:?}");
    }
    let mut page = audit(&["--limit", "3"]);
    let more = page.pop().unwrap();
    assert_eq!(page, all[..3]);
    let place = more.strip_prefix("more\t").unwrap().split_once(' ').unwrap();
    assert_eq!(audit(&["--limit", "3", place.0, place.1]), all[3..]);

    for (filters, why) in [
        (&["--limit", "0"][..], "must be 1 to 1000"),
        (&["--limit", "1001"], "must be 1 to 1000"),
        (&["--limit", "many"], "--limit is a number"),
        (&["--since", "yesterday"], "2027-01-31T09:00:00Z"),
        (&["--before", "7"], "the last line of an answer"),
        (&["--actor"], "usage:"),
        (&["--who", "alice"], "usage:"),
    ] {
        let (succeeded, said) = command(&cluster, &[("OSTRO_TOKEN", alice)], &[&["audit"], filters].concat());
        assert!(!succeeded && said.contains(why), "{filters:?}: {said}");
    }
    // Times that no database has, and a text that none can be asked for.
    for (at_ms, count) in [(i64::MAX, 4), (i64::MIN, 0)] {
        let before = Some(proto::AuditPlace { at_ms, id: 0 });
        assert_eq!(page_of(&cluster, alice, GetAuditRequest { before, ..Default::default() }).await, count);
        let since_ms = Some(at_ms);
        assert_eq!(page_of(&cluster, alice, GetAuditRequest { since_ms, ..Default::default() }).await, 4 - count);
    }
    let zero = GetAuditRequest { target: Some("\0".into()), ..Default::default() };
    let (leader, _) = cluster.lease().await.unwrap();
    let mut asked = client(&cluster.addresses()[leader]);
    refused(asked.get_audit(from(alice, zero)).await, Code::InvalidArgument);
    // An operator may change a limit, and not read who did.
    refused(asked.get_audit(from(tokens.of("bob"), GetAuditRequest::default())).await, Code::PermissionDenied);
    refused(asked.get_audit(GetAuditRequest::default()).await, Code::Unauthenticated);

    // An answer that takes too long is given up, and who asked hears what to do.
    let mut held = cluster.db.begin().await.unwrap();
    sqlx::query("lock table audit in access exclusive mode").execute(&mut *held).await.unwrap();
    let (succeeded, said) = command(&cluster, &[("OSTRO_TOKEN", alice)], &["audit"]);
    assert!(!succeeded && said.contains("narrow the question"), "{said}");
    held.rollback().await.unwrap();
    assert_eq!(audit(&[]), all);
}

/// Who reads a table keeps its new days from being made. A term needs only the day it begins in.
#[tokio::test(flavor = "multi_thread")]
async fn a_term_begins_while_a_reader_keeps_the_days_ahead_from_being_made() {
    let tokens = Tokens::with("audit_reader", &[("alice", &["data-eng"])]);
    let Some(mut cluster) = tokens.cluster("audit_reader", &[]).await else { return };
    let alice = tokens.of("alice").to_owned();
    done(&cluster, &alice, &["set-limit", "l", "1"]).await;
    days_ahead(&cluster).await;
    let last = "do $$ declare day text := to_char(current_date + 7, 'YYYYMMDD');
                begin execute format('drop table fact_%s, audit_%s', day, day); end $$";
    sqlx::raw_sql(last).execute(&cluster.db).await.unwrap();
    let mut reader = cluster.db.begin().await.unwrap();
    sqlx::query("select (select count(*) from audit), (select count(*) from fact)")
        .execute(&mut *reader)
        .await
        .unwrap();

    let (first, epoch) = cluster.lease().await.unwrap();
    cluster.servers[first].kill();
    let (second, next) = cluster.leader(epoch).await;
    done(&cluster, &alice, &["set-limit", "l", "2"]).await;
    let there = rows(&cluster, second, &alice).await;
    let told: Vec<_> = there.iter().map(|row| (row.epoch, what(row).2["capacity"].as_i64().unwrap())).collect();
    assert_eq!(told, [(epoch, 1), (next, 2)]);
    // Not because the days were there.
    let missing = "select count(*) from unnest(array['fact_', 'audit_']) name
                   where to_regclass(name || to_char(current_date + 7, 'YYYYMMDD')) is null";
    assert_eq!(cluster.count(missing).await, 2);
    reader.rollback().await.unwrap();
}

async fn page_of(cluster: &Cluster, token: &str, asked: GetAuditRequest) -> usize {
    let (leader, _) = cluster.lease().await.unwrap();
    page(cluster, leader, token, asked).await.rows.len()
}

/// What cannot be recorded is not done, whichever call it is.
#[tokio::test(flavor = "multi_thread")]
async fn a_caller_whose_name_or_groups_the_record_cannot_hold_changes_nothing() {
    let large: &str = "g".repeat(300_000).leak();
    let callers: [(_, &[_]); 3] =
        [("alice", &["data-eng"]), ("large", &["data-eng", large]), ("zero\0", &["data-eng"])];
    let tokens = Tokens::with("audit_held", &callers);
    let Some(cluster) = tokens.cluster("audit_held", &[]).await else { return };
    let alice = tokens.of("alice");
    let file = cluster.directory.join("f.json");
    std::fs::write(&file, flow("f", &[("a", &[])], None)).unwrap();
    done(&cluster, alice, &["put-flow", file.to_str().unwrap()]).await;
    done(&cluster, alice, &["enable-feature", "schedule-pause"]).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let run = client(&cluster.addresses()[leader])
        .trigger(from(alice, proto::TriggerRequest { flow: "f".into(), key: "k".into(), ..Default::default() }))
        .await
        .unwrap()
        .into_inner()
        .run
        .to_string();
    for role in [&["put-role", "nightly", "read"][..], &["grant", "group:ops", "viewer"]] {
        done(&cluster, alice, role).await;
    }
    let (before, recorded) = (cluster.last_seq().await, rows(&cluster, leader, alice).await);
    let another = cluster.directory.join("g.json");
    std::fs::write(&another, flow("g", &[("a", &[])], None)).unwrap();
    for (name, why) in [("large", "300026 bytes"), ("zero\0", "zero character")] {
        for change in [
            &["put-flow", another.to_str().unwrap()][..],
            &["deactivate", "f"],
            &["pause", "f"],
            &["set-limit", "l", "1"],
            &["trigger", "f", "another"],
            &["cancel", &run],
            &["agent-gone", "w1"],
            &["enable-feature", "failure-cause"],
            &["put-role", "another", "read"],
            &["delete-role", "nightly"],
            &["grant", "group:ops", "admin"],
            &["revoke", "group:ops", "viewer"],
        ] {
            let (succeeded, said) = command(&cluster, &[("OSTRO_TOKEN", tokens.of(name))], change);
            assert!(!succeeded && said.contains("nothing was changed") && said.contains(why), "{change:?}: {said}");
            assert!(!said.contains("ggg") && !said.contains("zero\0"), "{change:?}: {said}");
        }
        // Reading is none of this.
        rows(&cluster, leader, tokens.of(name)).await;
    }
    assert_eq!((cluster.last_seq().await, rows(&cluster, leader, alice).await), (before, recorded));
}
