//! What is older than it is kept leaves the journal, the history and the record of who did what: by the leader's upkeep,
//! and by a `Cleanup`, asked of real servers.
#![allow(clippy::unwrap_used, clippy::panic)]

mod cluster;

use std::time::Duration;

use ostro_core::state::State;
use ostro_proto::v2::{self as proto, Cleaned, CleanupReply, CleanupRequest, GetAuditRequest, GetStateRequest};
use serde_json::{Value as Json, json};
use tokio::time::{Instant, sleep};
use tonic::Code;

use crate::cluster::{
    Cluster, HistoryDatabase, KEEP, Load, TestAgent, Tokens, client, command, done, flow, from, not_started, put_flow,
    refused, set_limit, trigger,
};

const DAYS: [&str; 2] = ["fact", "audit"];

/// Makes the partitions of both tables for these days before today.
async fn old_days(cluster: &Cluster, from: i32, to: i32) {
    let sql = "do $$ declare day date; part text; begin
                   for day in select generate_series(current_date - TO, current_date - FROM, interval '1 day')::date loop
                       foreach part in array array['fact', 'audit'] loop
                           execute format('create table %I partition of %I for values from (%L) to (%L)',
                                          part || '_' || to_char(day, 'YYYYMMDD'), part, day || 'Z', day + 1 || 'Z');
                       end loop;
                   end loop;
               end $$";
    let sql = sql.replace("TO,", &format!("{to},")).replace("FROM,", &format!("{from},"));
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&cluster.db).await.unwrap();
}

/// How many days old the past partitions of a table are, the newest first.
async fn ages(cluster: &Cluster, table: &str) -> Vec<i32> {
    let sql = "select current_date - to_date(right(relname, 8), 'YYYYMMDD') as age from pg_class
               where relkind = 'r' and relname ~ ('^' || $1 || '_[0-9]{8}$')
                 and to_date(right(relname, 8), 'YYYYMMDD') < current_date order by 1";
    sqlx::query_scalar(sql).bind(table).fetch_all(&cluster.db).await.unwrap()
}

/// So many runs of two tasks and three attempts that ended so many days and an hour ago, beside those of the servers.
async fn old_runs(history: &HistoryDatabase, days: i64, first: i64, runs: i64) {
    let sql = "with made as (
                   insert into history.run (shard, run, flow, version, key, generation, trigger, params_json,
                                            created_at_ms, ended_at_ms, state, tasks, tasks_done)
                   select 0, n, 'old', '1', 'old' || n, 1, 'manual', '{}', 1,
                          (extract(epoch from now()) * 1000)::bigint - $1 * 86400000 - 3600000 - n, 'succeeded', 2, 2
                   from generate_series($2, $2 + $3 - 1) n returning run
               ), version as (
                   insert into history.flow_version (shard, flow, version, registered_at_ms, task_ids, graph_json)
                   values (0, 'old', '1', 1, '{a,b}', '{}'), (0, 'old', '2', 2, '{a,b}', '{}') on conflict do nothing
               ), tasks as (
                   insert into history.task (shard, run, position, id, state, attempts, user_failures, infra_failures)
                   select 0, run, p, chr(97 + p), 'succeeded', p + 1, p, 0 from made, generate_series(0, 1) p
               )
               insert into history.attempt (shard, run, position, number, agent, assigned_at_ms, outcome)
               select 0, run, p, n, 'w', 1, 'succeeded' from made, generate_series(0, 1) p, generate_series(1, p + 1) n";
    sqlx::query(sql).bind(days).bind(first).bind(runs).execute(&history.db).await.unwrap();
}

/// Everything that a cleanup could change, as counts and names.
async fn whole(cluster: &Cluster, history: &HistoryDatabase) -> (Vec<String>, Vec<i64>, Vec<i64>) {
    let parts =
        "select relname::text from pg_class where relkind = 'r' and relname ~ '^(fact|audit)_[0-9]{8}$' order by 1";
    let parts = sqlx::query_scalar(parts).fetch_all(&cluster.db).await.unwrap();
    let rows = "select count(*) from fact union all select count(*) from audit union all select count(*) from run_key";
    let rows = sqlx::query_scalar(rows).fetch_all(&cluster.db).await.unwrap();
    let past = "select count(*) from history.run union all select count(*) from history.task
                union all select count(*) from history.attempt union all select count(*) from history.flow_version";
    (parts, rows, sqlx::query_scalar(past).fetch_all(&history.db).await.unwrap())
}

/// Counts the partitions that each transaction drops, from now on.
async fn watch_drops(cluster: &Cluster) {
    let sql = "create table dropped (by bigint, name text);
               create function note_drop() returns event_trigger language plpgsql as $$ begin
                   insert into dropped select txid_current(), object_name from pg_event_trigger_dropped_objects()
                   where object_type = 'table' and object_name ~ '^(fact|audit)_[0-9]{8}$';
               end $$;
               create event trigger note_drop on sql_drop execute function note_drop()";
    sqlx::raw_sql(sql).execute(&cluster.db).await.unwrap();
}

/// How many partitions of this table each transaction has dropped, in order.
async fn drops(cluster: &Cluster, table: &str) -> Vec<i64> {
    let sql = "select count(*) from dropped where name like $1 || '%' group by by order by by";
    sqlx::query_scalar(sql).bind(table).fetch_all(&cluster.db).await.unwrap()
}

#[test]
fn a_wrong_age_stops_the_start() {
    for name in KEEP {
        let least = if name == "OSTRO_KEEP_JOURNAL_DAYS" { "30 to 3650" } else { "1 to 3650" };
        for wrong in ["0", "3651", "a month"] {
            let said = not_started(&[(name, wrong)]);
            assert!(said.contains(name) && said.contains(least), "{wrong}: {said}");
        }
    }
    let said = not_started(&[("OSTRO_KEEP_JOURNAL_DAYS", "29")]);
    assert!(said.contains("OSTRO_KEEP_JOURNAL_DAYS"), "{said}");
}

/// Ages are set that were not before, and the servers start again: the next leader lets go of 40 days of both tables,
/// and of the runs, while it takes triggers.
#[tokio::test(flavor = "multi_thread")]
async fn many_old_days_go_a_few_at_a_time_beside_a_leader_that_works() {
    let Some(history) = HistoryDatabase::make("upkeep").await else { return };
    let Some(mut cluster) = Cluster::start("upkeep", &[("OSTRO_HISTORY_URL", &history.url)]).await else { return };
    let addresses = cluster.addresses();
    put_flow(&addresses, flow("f", &[("a", &[])], None)).await;
    history.reaches(1).await;
    cluster.up("").await;
    for server in 0..3 {
        assert!(cluster.log(server).contains(r#"journal="30 days" history="for ever" audit="for ever""#));
        assert!(!cluster.log(server).contains("OSTRO_KEEP_HISTORY_DAYS is set"));
    }
    for server in &mut cluster.servers {
        server.kill();
    }
    watch_drops(&cluster).await;
    // 30 days old and younger stay whatever the age is: 30 is the least.
    old_days(&cluster, 30, 80).await;
    old_runs(&history, 41, 1_000_000, 1_500).await;
    old_runs(&history, 39, 2_000_000, 10).await;
    let kept = [(KEEP[0], "40"), (KEEP[1], "40"), (KEEP[2], "40")];
    cluster.env.extend(kept.map(|(name, days)| (name.into(), days.into())));
    let before = cluster.lease().await.map_or(0, |(_, epoch)| epoch);
    cluster.servers = (0..3).map(|server| cluster.server(server)).collect();
    let (leader, epoch) = cluster.leader(before).await;
    let load = Load::start(&addresses, Duration::from_millis(20));
    let old = "select count(*) from history.run where run between 1000000 and 1999999";
    let deadline = Instant::now() + Duration::from_secs(60);
    while ages(&cluster, "fact").await.len() > 11
        || ages(&cluster, "audit").await.len() > 11
        || sqlx::query_scalar::<_, i64>(old).fetch_one(&history.db).await.unwrap() > 0
    {
        assert!(Instant::now() < deadline, "the old days stay: {}", cluster.log(leader));
        sleep(Duration::from_millis(20)).await;
    }
    sleep(Duration::from_secs(1)).await;
    let runs = load.stop().await;
    assert!(runs.len() > 20, "{} triggers", runs.len());
    for table in DAYS {
        assert_eq!(ages(&cluster, table).await, (30..=40).collect::<Vec<_>>(), "{table}");
        assert_eq!(drops(&cluster, table).await, [8; 5], "{table}");
    }
    let left = "select count(*) from history.run where flow = 'old'";
    assert_eq!(sqlx::query_scalar::<_, i64>(left).fetch_one(&history.db).await.unwrap(), 10);
    assert_eq!(cluster.lease().await.map(|(_, epoch)| epoch), Some(epoch), "the term ended");
    let log = cluster.log(leader);
    assert!(!log.contains("the journal refused a batch"), "{log}");
    for said in [
        r#"journal="40 days" history="40 days" audit="40 days""#,
        "dropped old days of the journal gone=40",
        "dropped old days of the audit record gone=40",
        "removed old runs from the history runs=1500",
        "removed versions of flows that no run of the history uses versions=",
    ] {
        // The version that is left is of the runs that stay.
        assert_eq!(log.contains(said), !said.contains("versions="), "{said}: {log}");
    }
    // Nobody asked for it, and whoever does cannot have more of the record than that.
    let (succeeded, said) = command(&cluster, &[], &["cleanup", "--audit-days", "39"]);
    assert!(!succeeded && said.contains("OSTRO_KEEP_AUDIT_DAYS, which is 40 days at this server"), "{said}");
    assert_eq!(ages(&cluster, "audit").await, (30..=40).collect::<Vec<_>>());
    assert_eq!(cluster.count("select count(*) from audit where action = 'Cleanup'").await, 0);
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

/// A standby lets go of the journal's days after each snapshot of its own, by the same setting. The leader comes back to
/// them an hour after its term began.
#[tokio::test(flavor = "multi_thread")]
async fn a_standby_drops_the_journals_days_by_the_setting() {
    let env = [(KEEP[0], "40"), (KEEP[1], "40"), ("OSTRO_SNAPSHOT_SECS", "1")];
    let Some(cluster) = Cluster::start("cleanup_standby", &env).await else { return };
    let addresses = cluster.addresses();
    set_limit(&addresses, "l", 1).await;
    cluster.up("").await;
    for server in 0..3 {
        let log = cluster.log(server);
        assert!(log.contains(r#"history="does not apply here: no OSTRO_HISTORY_URL""#), "{log}");
        assert_eq!(log.matches("OSTRO_KEEP_HISTORY_DAYS is set and OSTRO_HISTORY_URL is not").count(), 1, "{log}");
    }
    // Made after the leader's first pass, which comes with the days ahead.
    sleep(Duration::from_secs(1)).await;
    old_days(&cluster, 35, 35).await;
    old_days(&cluster, 45, 45).await;
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut capacity = 1;
    while ages(&cluster, "fact").await.contains(&45) {
        assert!(Instant::now() < deadline, "no standby dropped it");
        capacity += 1;
        set_limit(&addresses, "l", capacity).await;
        sleep(Duration::from_millis(200)).await;
    }
    for more in 0..10 {
        set_limit(&addresses, "l", capacity + 1 + more).await;
        sleep(Duration::from_millis(300)).await;
    }
    assert_eq!(ages(&cluster, "fact").await, [35]);
    assert_eq!(ages(&cluster, "audit").await, [35, 45]);
    let (leader, _) = cluster.lease().await.unwrap();
    let said = |server: &usize| cluster.log(*server).contains("dropped old days of the journal gone=1");
    assert!((0..3).any(|server| server != leader && said(&server)) && !said(&leader));
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

/// One call, as `token`.
async fn clean(cluster: &Cluster, token: &str, request: CleanupRequest) -> [Cleaned; 3] {
    let (leader, _) = cluster.lease().await.unwrap();
    let mut leads = client(&cluster.addresses()[leader]);
    loop {
        match leads.cleanup(from(token, request)).await {
            Ok(answer) => {
                let CleanupReply { journal, history, audit } = answer.into_inner();
                return [journal, history, audit].map(Option::unwrap);
            }
            // The leader's own, right after its term began.
            Err(refusal) if refusal.code() == Code::Aborted => sleep(Duration::from_millis(10)).await,
            Err(refusal) => panic!("{refusal:?}"),
        }
    }
}

/// The details of every `Cleanup` on record, the oldest first, all of alice.
async fn recorded(cluster: &Cluster, token: &str) -> Vec<Json> {
    let (leader, _) = cluster.lease().await.unwrap();
    let asked = GetAuditRequest { action: Some("Cleanup".into()), limit: Some(1_000), ..Default::default() };
    let rows = client(&cluster.addresses()[leader]).get_audit(from(token, asked)).await.unwrap().into_inner().rows;
    assert!(rows.iter().all(|row| (&*row.actor, &*row.target) == ("alice", "data")), "{rows:?}");
    rows.iter().rev().map(|row| serde_json::from_str(&row.details_json).unwrap()).collect()
}

fn went(days: Option<u32>, removed: u64) -> Cleaned {
    Cleaned { days, removed, ..Cleaned::default() }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cleanup_does_what_its_dry_run_said_and_is_on_record() {
    let tokens = Tokens::with("cleanup", &[("alice", &["data-eng"]), ("bob", &["watchers"])]);
    let Some(history) = HistoryDatabase::make("cleanup").await else { return };
    let more = [("OSTRO_HISTORY_URL", history.url.as_str()), (KEEP[0], "50"), (KEEP[2], "1")];
    let Some(cluster) = tokens.cluster("cleanup", &more).await else { return };
    let alice = tokens.of("alice");
    done(&cluster, alice, &["grant", "group:watchers", "operator"]).await;
    cluster.up(alice).await;
    done(&cluster, alice, &["enable-feature", "schedule-pause"]).await;
    history.reaches(1).await;
    // The leader's first pass, which comes with the days ahead, would take days of the record by the setting.
    sleep(Duration::from_secs(1)).await;
    // Ten days of each table and 2,500 runs are old at the ages asked for below, and one day waits for a snapshot.
    old_days(&cluster, 45, 54).await;
    let late = "update fact set at = now() - interval '54 days' where seq = (select max(seq) from fact)";
    sqlx::raw_sql(late).execute(&cluster.db).await.unwrap();
    old_runs(&history, 10, 1_000_000, 2_500).await;
    old_runs(&history, 2, 2_000_000, 5).await;
    let before = whole(&cluster, &history).await;

    // By the settings alone, then by the numbers of the call.
    let dry = CleanupRequest { dry_run: true, ..Default::default() };
    let waits = Cleaned { waiting: 1, ..went(Some(50), 3) };
    assert_eq!(clean(&cluster, alice, dry).await, [waits, went(None, 0), went(Some(1), 10)]);
    let asked =
        |dry_run| CleanupRequest { dry_run, journal_days: Some(44), history_days: Some(9), audit_days: Some(52) };
    let told = clean(&cluster, alice, asked(true)).await;
    let journal = Cleaned { waiting: 1, ..went(Some(44), 9) };
    assert_eq!(told, [journal, went(Some(9), 2_500), went(Some(52), 2)]);
    assert_eq!(whole(&cluster, &history).await, before, "a dry run changed something");
    assert!(recorded(&cluster, alice).await.is_empty(), "a dry run is on record");

    assert_eq!(clean(&cluster, alice, asked(false)).await, told);
    assert_eq!(ages(&cluster, "fact").await, [54]);
    assert_eq!(ages(&cluster, "audit").await, (45..=52).collect::<Vec<_>>());
    let (_, rows, past) = whole(&cluster, &history).await;
    assert_eq!(rows, [before.1[0], before.1[1] + 1, before.1[2]]);
    // The version 1 has five runs left and the version 2 is the newest.
    assert_eq!(past, [before.2[0] - 2_500, before.2[1] - 5_000, before.2[2] - 7_500, before.2[3]]);

    // Nothing is old enough now, and who asked is on record all the same. The record of today outlives the shortest age.
    let shortest = CleanupRequest { audit_days: Some(1), ..Default::default() };
    let [_, _, audit] = clean(&cluster, alice, shortest).await;
    assert_eq!(audit, went(Some(1), 8));
    let [journal, _, audit] = clean(&cluster, alice, shortest).await;
    assert_eq!((journal.removed, audit), (0, went(Some(1), 0)));
    let by_setting = json!({"journal_days": 50, "history_days": null, "audit_days": 1});
    let asked_for = json!({"journal_days": 44, "history_days": 9, "audit_days": 52});
    assert_eq!(recorded(&cluster, alice).await, [asked_for, by_setting.clone(), by_setting]);

    // Who may not, where not, and with what not.
    let (leader, _) = cluster.lease().await.unwrap();
    let before = whole(&cluster, &history).await;
    let mut leads = client(&cluster.addresses()[leader]);
    refused(leads.cleanup(from(tokens.of("bob"), asked(false))).await, Code::PermissionDenied);
    refused(leads.cleanup(from(tokens.of("bob"), dry)).await, Code::PermissionDenied);
    refused(leads.cleanup(asked(false)).await, Code::Unauthenticated);
    for server in (0..3).filter(|&server| server != leader) {
        for request in [asked(false), dry] {
            let answer = client(&cluster.addresses()[server]).cleanup(from(alice, request)).await;
            let refusal = refused(answer, Code::Unavailable);
            assert!(ostro_proto::is_standby(&refusal), "{refusal:?}");
            let named = refusal.metadata().get(ostro_proto::LEADER).unwrap();
            assert_eq!(named.to_str().unwrap(), cluster.addresses()[leader]);
        }
    }
    for (field, wrong) in [
        ("journal_days: must be 30 to 3650", CleanupRequest { journal_days: Some(29), ..dry }),
        ("journal_days: must be 30 to 3650", CleanupRequest { journal_days: Some(3651), ..Default::default() }),
        ("history_days: must be 1 to 3650", CleanupRequest { history_days: Some(0), ..Default::default() }),
        ("audit_days: must be 1 to 3650", CleanupRequest { audit_days: Some(3651), ..Default::default() }),
    ] {
        let refusal = refused(leads.cleanup(from(alice, wrong)).await, Code::InvalidArgument);
        assert_eq!(refusal.message(), field);
    }
    assert_eq!(whole(&cluster, &history).await, before);
    tokens.unsaid(&cluster);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_command_prints_a_line_for_each_kind() {
    let tokens = Tokens::with("cleanup_line", &[("alice", &["data-eng"])]);
    let Some(history) = HistoryDatabase::make("cleanup_line").await else { return };
    let more = [("OSTRO_HISTORY_URL", history.url.as_str()), (KEEP[2], "1")];
    let Some(cluster) = tokens.cluster("cleanup_line", &more).await else { return };
    let alice = tokens.of("alice");
    done(&cluster, alice, &["set-limit", "l", "1"]).await;
    history.reaches(1).await;
    // The leader's first pass, which comes with the days ahead, would take days of the record by the setting.
    sleep(Duration::from_secs(1)).await;
    old_days(&cluster, 36, 45).await;
    sqlx::raw_sql("update fact set at = now() - interval '45 days'").execute(&cluster.db).await.unwrap();
    old_runs(&history, 3, 1_000_000, 12).await;
    let lines = |arguments: &[&str]| {
        let (succeeded, said) = command(&cluster, &[("OSTRO_TOKEN", alice)], &[&["cleanup"], arguments].concat());
        assert!(succeeded, "{arguments:?}: {said}");
        said
    };
    let all = ["--journal-days", "40", "--history-days", "2", "--audit-days", "44"];
    assert_eq!(
        lines(&[&["--dry-run"], &all[..]].concat()),
        "journal\t40 days\t4 days would go\t1 days wait for a snapshot or an archive\n\
         history\t2 days\t12 runs would go\n\
         audit\t44 days\t1 days would go\n"
    );
    assert_eq!(
        lines(&all),
        "journal\t40 days\t4 days removed\t1 days wait for a snapshot or an archive\n\
         history\t2 days\t12 runs removed\n\
         audit\t44 days\t1 days removed\n"
    );
    assert_eq!(
        lines(&["--audit-days", "1", "--dry-run"]),
        "journal\t30 days\t5 days would go\t1 days wait for a snapshot or an archive\n\
         history\tfor ever\t0 runs would go\n\
         audit\t1 days\t9 days would go\n"
    );
    for (arguments, why) in [
        (&["--journal-days", "29"][..], "journal_days: must be 30 to 3650"),
        (&["--audit-days", "-1"], "--audit-days is a number of days"),
        (&["--history-days"], "usage:"),
        (&["--run-days", "3"], "usage:"),
        (&["now"], "usage:"),
    ] {
        let (succeeded, said) = command(&cluster, &[("OSTRO_TOKEN", alice)], &[&["cleanup"], arguments].concat());
        assert!(!succeeded && said.contains(why), "{arguments:?}: {said}");
    }
    // The dump of somebody else keeps the record's days, and the term goes on.
    let (_, epoch) = cluster.lease().await.unwrap();
    let mut dump = cluster.db.begin().await.unwrap();
    sqlx::query("select from audit").execute(&mut *dump).await.unwrap();
    let (succeeded, held) = command(&cluster, &[("OSTRO_TOKEN", alice)], &["cleanup", "--audit-days", "1"]);
    assert!(!succeeded && held.contains("not everything that is old could go"), "{held}");
    assert!(held.contains("audit\t1 days\t0 days removed\tstopped: somebody reads it"), "{held}");
    assert!(held.contains("journal\t30 days\t5 days removed"), "{held}");
    dump.rollback().await.unwrap();
    assert_eq!(cluster.lease().await.map(|(_, epoch)| epoch), Some(epoch));
}

async fn state_at(cluster: &Cluster, server: usize, seq: i64) -> State {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(reply) = client(&cluster.addresses()[server]).get_state(GetStateRequest {}).await {
            let reply = reply.into_inner();
            if reply.seq == seq {
                return serde_json::from_str(&reply.state_json).unwrap();
            }
        }
        assert!(Instant::now() < deadline, "server {server} never got to seq {seq}: {}", cluster.log(server));
        sleep(Duration::from_millis(50)).await;
    }
}

/// Every fact of a run that ended, its history and its snapshot's days are gone, and its key is taken all the same.
#[tokio::test(flavor = "multi_thread")]
async fn inv5_inv6_after_a_cleanup_a_key_stays_taken_and_the_state_is_rebuilt_the_same() {
    let Some(history) = HistoryDatabase::make("cleanup_keys").await else { return };
    let env = [("OSTRO_HISTORY_URL", history.url.as_str()), ("OSTRO_SNAPSHOT_SECS", "1"), (KEEP[2], "1")];
    let Some(mut cluster) = Cluster::start("cleanup_keys", &env).await else { return };
    let addresses = cluster.addresses();
    put_flow(&addresses, flow("f", &[("a", &[])], None)).await;
    let agent = TestAgent::start("w", 10, addresses.clone(), |_| Duration::from_millis(10), cluster.db.clone());
    let first = trigger(&addresses, "f", "long ago").await;
    assert!(!first.existed);
    // History's tables are made by the server that writes it, beside its start: they may not be there yet.
    history.reaches(1).await;
    let deadline = Instant::now() + Duration::from_secs(60);
    while !history.ends().await.contains_key(&first.run) {
        assert!(Instant::now() < deadline, "the run does not end");
        sleep(Duration::from_millis(50)).await;
    }
    drop(agent);
    let old = cluster.last_seq().await;
    // Snapshots are written only as the journal grows: until the three that are kept cover all of that.
    let mut number = 0;
    while cluster.count("select case when count(*) = 3 then min(seq) else 0 end from snapshot").await <= old {
        assert!(Instant::now() < deadline, "no three snapshots");
        trigger(&addresses, "f", &format!("later {number}")).await;
        number += 1;
        sleep(Duration::from_millis(300)).await;
    }
    old_days(&cluster, 45, 45).await;
    let sql = "update fact set at = now() - interval '45 days' where seq <= $1";
    sqlx::query(sql).bind(old).execute(&cluster.db).await.unwrap();
    let past = "update history.run set ended_at_ms = 1 where run = $1";
    sqlx::query(past).bind(first.run).execute(&history.db).await.unwrap();
    // The servers remember a run for an hour. This key stands for one older than that: only its row knows it.
    let forgotten =
        "insert into run_key (shard, flow_id, run_key, run_id, generation) values (0, 'f', 'forgotten', 4242, 1)";
    sqlx::raw_sql(forgotten).execute(&cluster.db).await.unwrap();

    let (leader, epoch) = cluster.lease().await.unwrap();
    let shortest =
        CleanupRequest { journal_days: Some(30), history_days: Some(1), audit_days: Some(1), dry_run: false };
    let answer = client(&addresses[leader]).cleanup(shortest).await.unwrap().into_inner();
    let removed = [answer.journal, answer.history, answer.audit].map(|kind| kind.unwrap().removed);
    // A standby may have dropped the journal's day before, after its own snapshot.
    assert_eq!(removed[1..], [1, 1]);
    assert_eq!(cluster.journal().await.first().map(|(seq, _)| *seq), Some(old + 1));
    assert!(!history.ends().await.contains_key(&first.run));

    // One that folded every fact, and one that starts from what is left.
    let restarted = (leader + 1) % 3;
    cluster.servers[restarted].kill();
    cluster.servers[restarted] = cluster.server(restarted);
    let seq = cluster.last_seq().await;
    assert_eq!(state_at(&cluster, leader, seq).await, state_at(&cluster, restarted, seq).await);

    for next in [false, true] {
        if next {
            cluster.servers[leader].kill();
            cluster.leader(epoch).await;
        }
        let seq = cluster.last_seq().await;
        for (key, run) in [("forgotten", 4242), ("long ago", first.run)] {
            let again = trigger(&addresses, "f", key).await;
            assert_eq!((again.run, again.existed), (run, true), "{key}, of the next leader: {next}");
        }
        assert_eq!(cluster.last_seq().await, seq, "a second run was made");
    }
    let keys = "select count(*) from run_key where run_key in ('long ago', 'forgotten')";
    assert_eq!(cluster.count(keys).await, 2);
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

/// The caller's name has to fit on the record, as for every change.
#[tokio::test(flavor = "multi_thread")]
async fn a_caller_that_cannot_be_recorded_removes_nothing() {
    let tokens = Tokens::with("cleanup_zero", &[("alice", &["data-eng"]), ("zero\0", &["data-eng"])]);
    let Some(cluster) = tokens.cluster("cleanup_zero", &[(KEEP[2], "1")]).await else { return };
    done(&cluster, tokens.of("alice"), &["set-limit", "l", "1"]).await;
    // The leader's first pass, which comes with the days ahead, would take days of the record by the setting.
    sleep(Duration::from_secs(1)).await;
    old_days(&cluster, 45, 46).await;
    let zero = tokens.of("zero\0");
    let (succeeded, said) = command(&cluster, &[("OSTRO_TOKEN", zero)], &["cleanup", "--audit-days", "1"]);
    assert!(!succeeded && said.contains("zero character"), "{said}");
    for table in DAYS {
        assert_eq!(ages(&cluster, table).await, [45, 46]);
    }
    // To ask changes nothing and needs no row.
    let said = done(&cluster, zero, &["cleanup", "--dry-run", "--audit-days", "1"]).await;
    assert!(said.contains("audit\t1 days\t2 days would go"), "{said}");
    let answered = client(&cluster.addresses()[cluster.lease().await.unwrap().0])
        .leader(from(zero, proto::LeaderRequest {}))
        .await;
    assert!(answered.is_ok(), "{answered:?}");
}
