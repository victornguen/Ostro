//! How the leader holds up when its database, its agents or its clients misbehave. Real server processes on a real
//! Postgres; the agents are played by the test.
#![allow(clippy::unwrap_used, clippy::panic)]

mod cluster;

use std::time::Duration;

use ostro_core::fact::{Cause, Fact};
use ostro_proto::v2::{self as proto, FromAgent, from_agent, to_agent};
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep, timeout};
use tokio_stream::wrappers::ReceiverStream;
use tonic::Code;

use crate::cluster::{
    Cluster, FakeAgent, Forwarder, TestAgent, address, ask, client, command_within, enable_feature, flow, put_flow,
    set_limit, trigger, trigger_with,
};

const ONE: [(&str, &[&str]); 1] = [("only", &[])];

async fn get_run(addresses: &[String], run: i64) -> Result<proto::GetRunReply, tonic::Status> {
    let mut last = None;
    for address in addresses {
        match client(address).get_run(proto::GetRunRequest { run }).await {
            Ok(reply) => return Ok(reply.into_inner()),
            Err(status) => last = Some(status),
        }
    }
    Err(last.unwrap())
}

/// Holds the lease row so that no batch can commit, and watches what the agent gets meanwhile.
#[tokio::test(flavor = "multi_thread")]
async fn inv2_nothing_is_sent_before_its_facts_are_committed() {
    let Some(cluster) = Cluster::start("commit_first", &[]).await else { return };
    let addresses = cluster.addresses();
    put_flow(&addresses, flow("f", &ONE, None)).await;
    let mut agent = FakeAgent::attach(&addresses, "fake", 10).await;
    sleep(Duration::from_millis(300)).await; // its Up is decided

    // A batch updates this row first, so it waits here; its lock timeout is 1 s, and it tries again.
    let mut lock = cluster.db.begin().await.unwrap();
    sqlx::query("select from core_lease for update").execute(&mut *lock).await.unwrap();
    let trigger = tokio::spawn({
        let addresses = addresses.clone();
        async move { trigger(&addresses, "f", "r").await }
    });
    // Well within the lease, which a leader that cannot renew gives up after 5 s.
    let early = agent.next(Duration::from_millis(2500)).await;
    assert!(early.is_none(), "invariant 2: {early:?} left before its batch was committed");
    assert!(!trigger.is_finished(), "the trigger was answered before it was committed");
    lock.commit().await.unwrap();

    let assign = agent.next(Duration::from_secs(5)).await.unwrap();
    let Some(to_agent::Message::Assign(assign)) = assign.message else { panic!("{assign:?}") };
    assert!(!trigger.await.unwrap().existed);
    let token = assign.token.unwrap();
    // The same for `Start`, which waits for the attempt's `TaskRunning`.
    let mut lock = cluster.db.begin().await.unwrap();
    sqlx::query("select from core_lease for update").execute(&mut *lock).await.unwrap();
    agent.say(from_agent::Message::Accepted(token)).await;
    let early = agent.next(Duration::from_millis(2500)).await;
    assert!(early.is_none(), "invariant 2: {early:?} left before its TaskRunning was committed");
    lock.commit().await.unwrap();
    let start = agent.next(Duration::from_secs(5)).await.unwrap();
    assert_eq!(start.message, Some(to_agent::Message::Start(token)));
    let sql = "select count(*) from fact where kind = 'task_running'";
    assert_eq!(cluster.count(sql).await, 1);
}

/// Agent `w` as it says itself, with these features.
fn replaced(features: &[&str]) -> proto::Up {
    proto::Up {
        agent: "w".into(),
        pool: "p".into(),
        capacity: 1,
        features: features.iter().map(|&feature| feature.to_owned()).collect(),
        ..Default::default()
    }
}

/// Flow `f` of one task, of packed code.
fn packed() -> String {
    let mut packed: serde_json::Value = serde_json::from_str(&flow("f", &ONE, None)).unwrap();
    packed["image"] = serde_json::json!(format!("code:sha256:{}", "0".repeat(64)));
    packed.to_string()
}

/// With the feature off no such flow gets in; with it on, its work waits for an agent that says it can read secrets,
/// and carries their names.
#[tokio::test(flavor = "multi_thread")]
async fn work_that_declares_secrets_goes_only_to_an_agent_that_can_read_them() {
    let Some(cluster) = Cluster::start("secretive", &[]).await else { return };
    let addresses = cluster.addresses();
    let mut ir: serde_json::Value = serde_json::from_str(&flow("f", &ONE, None)).unwrap();
    ir["tasks"][0]["secrets"] = serde_json::json!(["crm", "warehouse"]);
    set_limit(&addresses, "waits for a leader", 1).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let request = proto::PutFlowRequest { ir_json: ir.to_string() };
    let refused = client(&addresses[leader]).put_flow(request).await.unwrap_err();
    let off = (Code::FailedPrecondition, "the feature secrets is not enabled on this cluster");
    assert_eq!((refused.code(), refused.message()), off);
    assert_eq!(cluster.count("select count(*) from fact").await, 1, "the limit alone");

    enable_feature(&addresses, "secrets").await;
    put_flow(&addresses, ir.to_string()).await;
    let mut without = FakeAgent::attach_as(&addresses, replaced(&["code"])).await;
    trigger(&addresses, "f", "r").await;
    assert_eq!(without.next(Duration::from_secs(1)).await, None, "it cannot read secrets");
    let up = proto::Up { agent: "new".into(), ..replaced(&["secrets"]) };
    let mut with = FakeAgent::attach_as(&addresses, up).await;
    let assign = with.next(Duration::from_secs(5)).await.and_then(|message| message.message);
    let Some(to_agent::Message::Assign(proto::Assign { work: Some(work), .. })) = assign else { panic!("{assign:?}") };
    assert_eq!(work.secrets, ["crm", "warehouse"]);
}

/// Until so many statements on the cluster's database wait for a lock. Not the leader's notifications, which wait for
/// their turn on the server whatever its batches wait for.
async fn wait_for_lock(cluster: &Cluster, statements: i64) {
    let sql = "select count(*) from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'
                 and query not like 'select pg_notify%'";
    let deadline = Instant::now() + Duration::from_secs(5);
    while cluster.count(sql).await < statements {
        assert!(Instant::now() < deadline, "too few statements wait for a lock");
        sleep(Duration::from_millis(10)).await;
    }
}

fn assigned(message: Option<proto::ToAgent>) -> proto::Token {
    let Some(to_agent::Message::Assign(assign)) = message.clone().and_then(|message| message.message) else {
        panic!("not an assignment: {message:?}")
    };
    assign.token.unwrap()
}

/// An assignment that waits for its commit was decided for one stream of an agent. It does not go to a later stream of
/// that name, which may be one of a build without the feature the work needs.
#[tokio::test(flavor = "multi_thread")]
async fn work_that_was_on_its_way_to_an_agent_does_not_reach_the_one_that_took_its_name() {
    let Some(cluster) = Cluster::start("replaced", &[]).await else { return };
    let addresses = cluster.addresses();
    put_flow(&addresses, packed()).await;
    let with = FakeAgent::attach_as(&addresses, replaced(&["code"])).await;
    sleep(Duration::from_millis(300)).await; // its Up is decided

    // No fact can be written meanwhile; the leader tries the batch again.
    let mut lock = cluster.db.begin().await.unwrap();
    sqlx::query("lock table fact in share mode").execute(&mut *lock).await.unwrap();
    let trigger = tokio::spawn({
        let addresses = addresses.clone();
        async move { trigger(&addresses, "f", "r").await }
    });
    wait_for_lock(&cluster, 1).await; // the batch with the assignment
    drop(with);
    let mut without = FakeAgent::attach_as(&addresses, replaced(&[])).await;
    sleep(Duration::from_millis(300)).await; // and so is the new Up
    lock.commit().await.unwrap();
    let run = trigger.await.unwrap().run;
    let heard = without.next(Duration::from_secs(1)).await;
    assert_eq!(heard, None, "it was decided for the stream before");
    assert_eq!(cluster.count("select count(*) from fact where kind = 'task_assigned'").await, 1);

    // Nobody accepted it, so an agent that has the feature gets the next attempt.
    let up = proto::Up { agent: "new".into(), ..replaced(&["code"]) };
    let mut new = FakeAgent::attach_as(&addresses, up).await;
    let next = assigned(new.next(Duration::from_secs(20)).await);
    assert_eq!((next.run, next.attempt), (run, 2));
    new.say(from_agent::Message::Accepted(next)).await;
    let start = new.next(Duration::from_secs(5)).await.unwrap();
    assert_eq!(start.message, Some(to_agent::Message::Start(next)));
    assert_eq!(cluster.count("select count(*) from fact where kind = 'task_running'").await, 1);
}

/// The same for a `Start`: with an assignment that was sent twice, the second still on its way, the agent that took the
/// name would have the attempt and start it.
#[tokio::test(flavor = "multi_thread")]
async fn a_start_that_was_on_its_way_to_an_agent_does_not_reach_the_one_that_took_its_name() {
    let Some(cluster) = Cluster::start("restarted", &[]).await else { return };
    let addresses = cluster.addresses();
    put_flow(&addresses, packed()).await;
    let mut with = FakeAgent::attach_as(&addresses, replaced(&["code"])).await;
    sleep(Duration::from_millis(300)).await; // its Up is decided

    // Every batch needs the row, an empty one too.
    let hold = "select from core_lease for update";
    let mut first = cluster.db.begin().await.unwrap();
    sqlx::query(hold).execute(&mut *first).await.unwrap();
    let trigger = tokio::spawn({
        let addresses = addresses.clone();
        async move { trigger(&addresses, "f", "r").await }
    });
    wait_for_lock(&cluster, 1).await; // the batch with the assignment
    // Next in line for the row, so that the batch after that one waits as well.
    let second = tokio::spawn({
        let db = cluster.db.clone();
        async move {
            let mut second = db.begin().await.unwrap();
            sqlx::query(hold).execute(&mut *second).await.unwrap();
            second
        }
    });
    wait_for_lock(&cluster, 2).await;
    // Its list does not have the attempt yet, so the assignment is sent again, with the next batch.
    with.say(from_agent::Message::Up(replaced(&["code"]))).await;
    sleep(Duration::from_millis(100)).await;
    first.commit().await.unwrap();
    let token = assigned(with.next(Duration::from_secs(5)).await);
    let second = second.await.unwrap();
    with.say(from_agent::Message::Accepted(token)).await;
    sleep(Duration::from_millis(100)).await; // its start is decided
    drop(with);
    let mut without = FakeAgent::attach_as(&addresses, replaced(&[])).await;
    sleep(Duration::from_millis(100)).await;
    second.commit().await.unwrap();

    let mut heard = Vec::new();
    while let Some(message) = without.next(Duration::from_secs(1)).await {
        heard.extend(message.message);
    }
    assert_eq!(heard, [], "they were decided for the stream before");
    assert_eq!(cluster.count("select count(*) from fact where kind = 'task_running'").await, 1, "no start was decided");

    // The core counts it as running until its lease is over. It tells whoever has the name what it asks for.
    without.say(from_agent::Message::AskStart(token)).await;
    let answer = without.next(Duration::from_secs(5)).await.unwrap();
    assert_eq!(answer.message, Some(to_agent::Message::Abandon(token)));
    trigger.await.unwrap();
}

/// Messages the core cannot use are ignored, and a result it cannot use counts as a failure: ending the stream
/// would make the agent send the same again, for ever.
#[tokio::test(flavor = "multi_thread")]
async fn a_malformed_message_from_an_agent_is_ignored_or_counted_as_a_failure() {
    let Some(cluster) = Cluster::start("malformed", &[]).await else { return };
    let addresses = cluster.addresses();
    put_flow(&addresses, flow("f", &ONE, None)).await;
    let mut agent = FakeAgent::attach(&addresses, "fake", 1).await;
    let wide = proto::Token { run: 1, task: 70_000, attempt: 1, nonce: 1 };
    agent.say(from_agent::Message::Renew(proto::Renew { token: Some(wide), seq: 1 })).await;
    agent.say(from_agent::Message::Result(proto::Result { token: None, outcome: None })).await;

    let run = trigger(&addresses, "f", "r").await.run;
    let assign = agent.next(Duration::from_secs(10)).await.unwrap();
    let Some(to_agent::Message::Assign(assign)) = assign.message else { panic!("{assign:?}") };
    let token = assign.token.unwrap();
    agent.say(from_agent::Message::Accepted(token)).await;
    assert_eq!(agent.next(Duration::from_secs(10)).await.unwrap().message, Some(to_agent::Message::Start(token)));
    // An outcome a newer agent might know: the attempt fails, without retries left here.
    agent.say(from_agent::Message::Result(proto::Result { token: Some(token), outcome: None })).await;
    let settled = agent.next(Duration::from_secs(10)).await.unwrap();
    assert_eq!(settled.message, Some(to_agent::Message::Settled(token)));
    let deadline = Instant::now() + Duration::from_secs(10);
    while get_run(&addresses, run).await.map(|r| r.state).ok().as_deref() != Some("failed") {
        assert!(Instant::now() < deadline, "the run did not fail");
        sleep(Duration::from_millis(50)).await;
    }
}

/// Once the feature is enabled, an agent's failure says whose it is and why: the journal, and `GetRun` while the run
/// lasts, keep at most 1,000 bytes of the reason, an infrastructure failure spends the platform's budget, and no
/// server logs the reason.
/// A standby answers `EnableFeature` like a standby, and the leader refuses a feature it does not know.
#[tokio::test(flavor = "multi_thread")]
async fn an_enabled_failure_cause_reaches_the_journal_and_get_run() {
    let Some(cluster) = Cluster::start("failure_cause", &[]).await else { return };
    let addresses = cluster.addresses();
    put_flow(&addresses, flow("f", &ONE, None)).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let enable = |name: &str| proto::EnableFeatureRequest { name: name.into() };
    let standby = client(&addresses[(leader + 1) % 3]).enable_feature(enable("failure-cause")).await.unwrap_err();
    assert!(ostro_proto::is_standby(&standby), "{standby}");
    let unknown = client(&addresses[leader]).enable_feature(enable("from-a-newer-binary")).await.unwrap_err();
    assert_eq!(unknown.code(), Code::InvalidArgument, "{unknown}");
    enable_feature(&addresses, "failure-cause").await;
    enable_feature(&addresses, "failure-cause").await;
    assert_eq!(cluster.count("select count(*) from fact where kind = 'feature_enabled'").await, 1);

    let mut agent = FakeAgent::attach(&addresses, "fake", 1).await;
    let run = trigger(&addresses, "f", "r").await.run;
    let start = async |agent: &mut FakeAgent| {
        let assign = agent.next(Duration::from_secs(10)).await.unwrap();
        let Some(to_agent::Message::Assign(assign)) = assign.message else { panic!("{assign:?}") };
        let token = assign.token.unwrap();
        agent.say(from_agent::Message::Accepted(token)).await;
        assert_eq!(agent.next(Duration::from_secs(10)).await.unwrap().message, Some(to_agent::Message::Start(token)));
        token
    };
    let token = start(&mut agent).await;
    // One attempt allowed and no retry asked for: the task runs again all the same.
    let reason = format!("secret-in-reason {}", "é".repeat(600));
    let failure = proto::Failure { retry: false, infra: true, reason: reason.clone() };
    let outcome = Some(proto::result::Outcome::Failure(failure));
    agent.say(from_agent::Message::Result(proto::Result { token: Some(token), outcome })).await;
    assert_eq!(agent.next(Duration::from_secs(10)).await.unwrap().message, Some(to_agent::Message::Settled(token)));
    let token = start(&mut agent).await;

    let kept = &reason[..reason.char_indices().map(|(at, _)| at).take_while(|&at| at <= 1000).last().unwrap()];
    assert_eq!(kept.len(), 999, "cut between characters");
    let failed = cluster.journal().await.into_iter().find_map(|(_, fact)| match fact {
        Fact::TaskFailed { cause, retry_at, reason, .. } => Some((cause, retry_at.is_some(), reason)),
        _ => None,
    });
    assert_eq!(failed, Some((Cause::Infra, true, Some(kept.to_owned()))));
    for address in &addresses {
        let view = client(address).get_run(proto::GetRunRequest { run }).await.unwrap().into_inner();
        assert_eq!(view.tasks[0].reason, kept, "{address}");
    }
    // Once its run has ended, only the journal keeps the reason of the task's last failure.
    let last = "secret-in-reason, the last one";
    let failure = proto::Failure { retry: false, infra: false, reason: last.into() };
    let outcome = Some(proto::result::Outcome::Failure(failure));
    agent.say(from_agent::Message::Result(proto::Result { token: Some(token), outcome })).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while get_run(&addresses, run).await.map(|r| r.state).ok().as_deref() != Some("failed") {
        assert!(Instant::now() < deadline, "the run did not fail");
        sleep(Duration::from_millis(50)).await;
    }
    let failed = cluster.journal().await.into_iter().rev().find_map(|(_, fact)| match fact {
        Fact::TaskFailed { cause, retry_at, reason, .. } => Some((cause, retry_at.is_some(), reason)),
        _ => None,
    });
    assert_eq!(failed, Some((Cause::User, false, Some(last.to_owned()))));
    for node in 0..3 {
        assert!(!cluster.log(node).contains("secret-in-reason"), "server {node} logged the reason");
    }
}

/// What clients are told: why a flow is refused, where the leader is, the run a known key has, and what is left of a
/// finished run.
#[tokio::test(flavor = "multi_thread")]
async fn clients_get_reasons_the_leader_and_the_run_of_a_known_key() {
    let Some(cluster) = Cluster::start("clients", &[]).await else { return };
    let addresses = cluster.addresses();
    let cycle: [(&str, &[&str]); 2] = [("a", &["b"]), ("b", &["a"])];
    put_flow(&addresses, flow("f", &ONE, None)).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let mut leader_client = client(&addresses[leader]);
    let refused = leader_client.put_flow(proto::PutFlowRequest { ir_json: flow("g", &cycle, None) }).await;
    let refused = refused.unwrap_err();
    assert!(refused.code() == Code::InvalidArgument && refused.message().contains("cycle"), "{refused}");

    // A node that does not listen yet answers like a standby without saying so.
    for address in &addresses {
        let deadline = Instant::now() + Duration::from_secs(30);
        while client(address).leader(proto::LeaderRequest {}).await.is_err() {
            assert!(Instant::now() < deadline, "{address} does not answer");
            sleep(Duration::from_millis(50)).await;
        }
    }
    let standby = (leader + 1) % 3;
    let request = proto::TriggerRequest { flow: "f".into(), key: "k".into(), params_json: String::new() };
    let refused = client(&addresses[standby]).trigger(request).await.unwrap_err();
    assert!(ostro_proto::is_standby(&refused), "{refused}");
    let named = refused.metadata().get(ostro_proto::LEADER).map(|value| value.to_str().unwrap().to_owned());
    assert_eq!(named.as_deref(), Some(addresses[leader].as_str()));
    let who = leader_client.leader(proto::LeaderRequest {}).await.unwrap().into_inner();
    assert_eq!(who.address, addresses[leader]);

    let _agent = TestAgent::start("agent", 1, addresses.clone(), |_: &_| Duration::ZERO, cluster.db.clone());
    let first = trigger(&addresses, "f", "k").await;
    assert!(!first.existed);
    let deadline = Instant::now() + Duration::from_secs(10);
    while get_run(&addresses, first.run).await.map(|r| r.state).ok().as_deref() != Some("succeeded") {
        assert!(Instant::now() < deadline, "the run did not finish");
        sleep(Duration::from_millis(50)).await;
    }
    let again = trigger(&addresses, "f", "k").await;
    assert_eq!((again.run, again.existed), (first.run, true));
    let missing = get_run(&addresses, 12_345).await.unwrap_err();
    assert!(missing.code() == Code::NotFound && missing.message().contains("does not have that run"), "{missing}");
    let unknown = proto::TriggerRequest { flow: "nope".into(), key: "k".into(), params_json: String::new() };
    assert_eq!(leader_client.trigger(unknown).await.unwrap_err().code(), Code::NotFound);
    // The text of a scheduled run's key is the schedule's.
    let reserved =
        proto::TriggerRequest { flow: "f".into(), key: "2026-12-21T18:00:00Z".into(), params_json: String::new() };
    let reserved = leader_client.trigger(reserved).await.unwrap_err();
    assert!(reserved.code() == Code::InvalidArgument && reserved.message().contains("scheduled"), "{reserved}");
    // A parameter the flow declares without a default must be given, and the refusal names it.
    let mut declared: serde_json::Value = serde_json::from_str(&flow("p", &ONE, None)).unwrap();
    declared["params"] = serde_json::json!({"day": {"type": {"kind": "date"}}, "n": {"type": {}, "default": 1}});
    put_flow(&addresses, declared.to_string()).await;
    let without = proto::TriggerRequest { flow: "p".into(), key: "k".into(), params_json: r#"{"n": 2}"#.into() };
    let without = leader_client.trigger(without).await.unwrap_err();
    assert_eq!(without.code(), Code::InvalidArgument, "{without}");
    assert_eq!(without.message(), "params: no value for day, which the flow declares without a default");
    assert!(!trigger_with(&addresses, "p", "k", r#"{"day": "2026-12-24"}"#).await.existed);
}

/// Only a run made by the flow's schedule, or by a local run's own node, has a partition: no client can name one, and
/// none is made up, also when the flow has a schedule.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_triggered_by_a_client_records_no_partition() {
    let Some(cluster) = Cluster::start("no_partition", &[]).await else { return };
    let addresses = cluster.addresses();
    let mut scheduled: serde_json::Value = serde_json::from_str(&flow("f", &ONE, None)).unwrap();
    // Once, in the year 2100.
    let at = 4_102_444_800_000_i64;
    let due = serde_json::json!({"at": at, "logical": at, "interval_start": at, "interval_end": at});
    scheduled["schedule"] = serde_json::json!({"kind": "dates", "runs": [due]});
    put_flow(&addresses, scheduled.to_string()).await;
    let mut agent = FakeAgent::attach(&addresses, "fake", 1).await;
    let run = trigger(&addresses, "f", "r").await.run;
    let assign = agent.next(Duration::from_secs(10)).await.unwrap();
    let Some(to_agent::Message::Assign(assign)) = assign.message else { panic!("{assign:?}") };
    assert_eq!(assign.work.unwrap().partition, None);
    let created = cluster.journal().await.into_iter().find_map(|(_, fact)| match fact {
        Fact::RunCreated { run, partition, .. } => Some((run, partition)),
        _ => None,
    });
    assert_eq!(created, Some((run, None)));
}

/// A batch the journal refuses is tried again until the lease runs out. The log names its facts and keys, never
/// their values.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_batch_is_logged_without_values() {
    let Some(cluster) = Cluster::start("refused", &[]).await else { return };
    let addresses = cluster.addresses();
    put_flow(&addresses, flow("f", &ONE, None)).await;
    sqlx::raw_sql(
        "create function refuse() returns trigger language plpgsql as $$
         begin raise exception 'refused for the test'; end $$;
         create trigger refuse before insert on run_key for each row when (new.run_key = 'poison')
             execute function refuse()",
    )
    .execute(&cluster.db)
    .await
    .unwrap();
    let request = proto::TriggerRequest {
        flow: "f".into(),
        key: "poison".into(),
        params_json: r#"{"password": "do-not-log-me"}"#.into(),
    };
    let refused = ask(&addresses, |mut c| {
        let request = request.clone();
        async move {
            match c.trigger(request).await {
                // The leader stepped down without the run: the request is not retried here.
                Err(status) if status.code() == Code::Unavailable && !ostro_proto::is_standby(&status) => {
                    Ok(tonic::Response::new(status))
                }
                other => other.map(|_| panic!("the poisoned run was created")),
            }
        }
    })
    .await;
    assert!(refused.message().contains("may or may not"), "{refused}");
    let logs: String = (0..3).map(|node| cluster.log(node)).collect();
    assert!(!logs.contains("do-not-log-me"), "a value got into the log");
    assert!(logs.contains("f/poison") && logs.contains("run_created"), "the log does not say what was refused");
    // The next leader goes on without it.
    sqlx::raw_sql("drop trigger refuse on run_key").execute(&cluster.db).await.unwrap();
    assert!(!trigger(&addresses, "f", "fine").await.existed);
}

/// Takes one change of the schema back, as if the servers started from now on were of the release that brings it. The
/// later ones stay: none of them needs it to be there before somebody archives.
async fn undo_a_change(db: &sqlx::PgPool) {
    sqlx::raw_sql("drop table fact_archive; delete from schema_change where version = 2").execute(db).await.unwrap();
}

async fn slow_down_the_change(db: &sqlx::PgPool, seconds: u32) {
    let sql = format!(
        "create function slow() returns event_trigger language plpgsql as $$ begin
             if exists (select from pg_event_trigger_ddl_commands()
                        where object_identity = 'public.fact_archive') then perform pg_sleep({seconds}); end if;
         end $$;
         create event trigger slow on ddl_command_end when tag in ('CREATE TABLE') execute function slow()"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(db).await.unwrap();
}

const CHANGED: &str = "select count(*) from schema_change where version = 2";

/// During a rolling upgrade the first node of the new release changes the schema, however long that takes, and whoever
/// leads goes on.
#[tokio::test(flavor = "multi_thread")]
async fn a_starting_node_changes_the_schema_while_the_leader_leads() {
    let Some(mut cluster) = Cluster::start("migrate", &[]).await else { return };
    let addresses = cluster.addresses();
    put_flow(&addresses, flow("f", &ONE, None)).await;
    let (leader, epoch) = cluster.lease().await.unwrap();
    // A node that is still making the new database's schema when one leads would make the undone change again at once.
    cluster.up("").await;
    undo_a_change(&cluster.db).await;
    slow_down_the_change(&cluster.db, 7).await; // longer than the lease
    let standby = (leader + 1) % 3;
    cluster.servers[standby].kill();
    let start = Instant::now();
    cluster.servers[standby] = cluster.server(standby);
    let (mut runs, mut followed) = (0, 0);
    while cluster.count(CHANGED).await == 0 {
        assert!(start.elapsed() < Duration::from_secs(30), "the change was not made");
        assert!(!trigger(&addresses, "f", &format!("run{runs}")).await.existed);
        runs += 1;
        // The node that makes the change follows and answers meanwhile.
        if let Ok(reply) = client(&addresses[standby]).get_state(proto::GetStateRequest {}).await {
            followed = reply.into_inner().seq;
        }
        sleep(Duration::from_millis(100)).await;
    }
    println!("the change was there after {:?}, {runs} runs were created meanwhile", start.elapsed());
    assert!(start.elapsed() >= Duration::from_secs(7) && runs > 10, "{:?}, {runs} runs", start.elapsed());
    assert!(followed > 10, "it did not follow beside the change: seq {followed}");
    assert_eq!(cluster.lease().await, Some((leader, epoch)));
}

/// It does not take the lease only to give it up either, which would keep an older node from leading.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_whose_schema_lacks_a_change_does_not_lead_and_says_so() {
    let Some(mut cluster) = Cluster::start("lacks", &[]).await else { return };
    put_flow(&cluster.addresses(), flow("f", &ONE, None)).await;
    let (_, epoch) = cluster.lease().await.unwrap();
    cluster.servers.iter_mut().for_each(cluster::Process::kill);
    undo_a_change(&cluster.db).await;
    // The change cannot be made: something else has the name.
    sqlx::raw_sql("create view fact_archive as select 1 as n").execute(&cluster.db).await.unwrap();
    let before = cluster.log(0).len();
    cluster.servers[0] = cluster.server(0);
    sleep(Duration::from_secs(10)).await; // two leases
    let log = cluster.log(0)[before..].to_owned();
    assert_eq!(cluster.count("select epoch from core_lease").await, epoch, "it took the lease:\n{log}");
    assert_eq!(cluster.lease().await, None);
    let said = "the schema lacks what this build needs: 0002 fact archive";
    assert!(log.contains(said) && log.contains("already exists"), "{log}");
    // The cause goes, and the node makes the change and leads by itself.
    sqlx::raw_sql("drop view fact_archive").execute(&cluster.db).await.unwrap();
    assert_eq!(cluster.leader(epoch).await, (0, epoch + 1));
    assert_eq!(cluster.count(CHANGED).await, 1);
}

/// As after a restore to an earlier moment: the nodes that run looked at their start, and the change was there.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_that_is_lost_under_running_nodes_is_made_before_one_leads() {
    let Some(mut cluster) = Cluster::start("undone", &[]).await else { return };
    put_flow(&cluster.addresses(), flow("f", &ONE, None)).await;
    let (leader, epoch) = cluster.lease().await.unwrap();
    sleep(Duration::from_secs(1)).await; // each node has looked
    undo_a_change(&cluster.db).await;
    cluster.servers[leader].kill();
    let (next, _) = cluster.leader(epoch).await;
    assert_ne!(next, leader);
    assert_eq!(cluster.count(CHANGED).await, 1);
}

/// What the server that makes a change finds when nothing passes on its connections any more, and nothing closes them.
#[derive(Clone, Copy, Debug)]
enum Silence {
    /// The host of the database vanished, and another one answers at its address: the session is nowhere.
    Vanished,
    /// Only the way to it is gone: Postgres goes on with the statement until its end.
    Cut,
    /// The same while the node waits for its turn, when no statement runs and no transaction is open.
    Waiting,
}

/// The first try is lost. The next one takes longer than two looks at its session, and is let be.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_whose_connection_falls_silent_is_given_up_and_made_again() {
    const TAKES: u32 = 12;
    // At once, for the time they take. In tasks: a cluster that is dropped blocks its thread.
    let cases = [Silence::Vanished, Silence::Cut, Silence::Waiting].map(|silence| tokio::spawn(lost(silence, TAKES)));
    for case in cases {
        case.await.unwrap();
    }
}

async fn lost(silence: Silence, takes: u32) {
    let name = format!("silent_{silence:?}").to_lowercase();
    let Some(mut cluster) = Cluster::start(&name, &[]).await else { return };
    put_flow(&cluster.addresses(), flow("f", &ONE, None)).await;
    let (_, epoch) = cluster.lease().await.unwrap();
    cluster.servers.iter_mut().for_each(cluster::Process::kill);
    undo_a_change(&cluster.db).await;
    slow_down_the_change(&cluster.db, takes).await;
    let mut turn = cluster.db.acquire().await.unwrap();
    if let Silence::Waiting = silence {
        sqlx::raw_sql("select pg_advisory_lock(1751741301, 0)").execute(&mut *turn).await.unwrap();
    }
    let forwarder = Forwarder::start(address(&cluster.url)).await;
    cluster.url = forwarder.url(&cluster.url);
    let before = cluster.log(0).len();
    cluster.servers[0] = cluster.server(0);
    let at_it = match silence {
        Silence::Waiting => {
            "select count(*) from pg_stat_activity where query like 'select pg_try_advisory_lock%'
                             and datname = current_database() and application_name = 'ostro'"
        }
        _ => "select count(*) from pg_stat_activity where wait_event = 'PgSleep' and datname = current_database()",
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    while cluster.count(at_it).await == 0 {
        assert!(Instant::now() < deadline, "{silence:?}: the node does not come to the change");
        sleep(Duration::from_millis(20)).await;
    }
    forwarder.fall_silent();
    let silent = Instant::now();
    match silence {
        Silence::Vanished => {
            let sql = "select count(pg_terminate_backend(pid)) from pg_stat_activity
                       where application_name = 'ostro' and datname = current_database()";
            cluster.count(sql).await;
        }
        Silence::Cut => {}
        Silence::Waiting => drop(turn.close().await),
    }
    let said = "the connection that changes the schema is lost";
    let log = |cluster: &Cluster| cluster.log(0)[before..].to_owned();
    // The statement that runs has to end first, if it goes on. Then Postgres gives the session 5 s, the node looks every
    // 5 s, and a busy machine adds something.
    let running = if let Silence::Cut = silence { takes.into() } else { 0 };
    let within = Duration::from_secs(running + 15);
    while !log(&cluster).contains(said) {
        assert!(silent.elapsed() < within, "{silence:?}: nothing said after {:?}\n{}", silent.elapsed(), log(&cluster));
        sleep(Duration::from_millis(20)).await;
    }
    let noticed = silent.elapsed();
    while cluster.count(CHANGED).await == 0 {
        assert!(silent.elapsed() < within + Duration::from_secs(30), "{silence:?}: not made\n{}", log(&cluster));
        sleep(Duration::from_millis(20)).await;
    }
    println!(
        "{silence:?}: noticed {noticed:?} after the silence, and the change was made after {:?}",
        silent.elapsed()
    );
    assert_eq!(cluster.leader(epoch).await.0, 0);
    assert_eq!(log(&cluster).matches(said).count(), 1, "{silence:?}:\n{}", log(&cluster));
}

/// An agent that does not read its messages is cut off, and the core assigns it nothing more: its tasks would wait
/// for an assignment that never arrives.
#[tokio::test(flavor = "multi_thread")]
async fn an_agent_that_stops_reading_gets_no_more_tasks() {
    let Some(cluster) = Cluster::start("unread", &[]).await else { return };
    let addresses = cluster.addresses();
    put_flow(&addresses, flow("f", &ONE, None)).await;
    let _reads = FakeAgent::attach(&addresses, "reads", 10).await;
    let unread = FakeAgent::attach(&addresses, "unread", 10).await;
    // Each `Renew` of an attempt the core does not know is answered with a `Kill`, which this agent never reads.
    let deadline = Instant::now() + Duration::from_secs(60);
    let (leader, _) = cluster.lease().await.unwrap();
    for nonce in 0.. {
        let renew = proto::Renew { token: Some(proto::Token { run: 1, task: 0, attempt: 1, nonce }), seq: nonce };
        let renew = FromAgent { message: Some(from_agent::Message::Renew(renew)) };
        // A server that has cut the stream reads no more of it, and need not reset it while what it sent is unread:
        // on a slow machine the send then waits for ever, with the cut long made. So a send that stalls looks too.
        let sent = timeout(Duration::from_secs(1), unread.to_core.send(renew)).await;
        let cut = |log: String| log.lines().any(|line| line.contains("connection lost") && line.contains("unread"));
        if matches!(sent, Ok(Err(_))) || ((sent.is_err() || nonce % 1000 == 0) && cut(cluster.log(leader))) {
            break;
        }
        assert!(Instant::now() < deadline, "the agent that does not read was never cut off:\n{}", cluster.log(leader));
    }
    sleep(Duration::from_secs(1)).await;
    let cut_at = cluster.last_seq().await;
    for n in 0..4 {
        trigger(&addresses, "f", &format!("r{n}")).await;
    }
    let assigned: Vec<String> = cluster
        .journal()
        .await
        .into_iter()
        .filter(|(seq, _)| *seq > cut_at)
        .filter_map(|(_, fact)| match fact {
            Fact::TaskAssigned { agent, .. } => Some(agent),
            _ => None,
        })
        .collect();
    assert_eq!(assigned, ["reads"; 4], "tasks were assigned to an agent whose stream was dropped");
}

/// A stream that never says `Up` holds a task and a connection; it is turned away.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_that_says_nothing_is_turned_away() {
    let Some(cluster) = Cluster::start("silent", &[]).await else { return };
    let addresses = cluster.addresses();
    put_flow(&addresses, flow("f", &ONE, None)).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let (_silent, messages) = mpsc::channel::<FromAgent>(1);
    let mut leader = client(&addresses[leader]);
    let attach = leader.attach(ReceiverStream::new(messages));
    let answer = timeout(Duration::from_secs(20), attach).await.expect("still waiting for the first message");
    assert_eq!(answer.unwrap_err().code(), Code::DeadlineExceeded);
}

/// The database cuts application names at 63 bytes, so a node whose holder name is longer could never lead.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::disallowed_types)]
async fn a_holder_name_the_database_would_refuse_stops_the_node_at_start() {
    let Some(cluster) = Cluster::start("holder", &[]).await else { return };
    // Shown in full: eight groups and a scope, over 63 bytes with the process id and the start time.
    let listen = "[1111:2222:3333:4444:5555:6666:7777:8888%4294967295]:65535";
    let mut node = std::process::Command::new(env!("CARGO_BIN_EXE_ostro-server"))
        .arg("serve")
        .env("OSTRO_DATABASE_URL", &cluster.url)
        .env("OSTRO_LISTEN", listen)
        .env_remove("OSTRO_TOKENS")
        .env_remove("OSTRO_AUTH")
        .env("OSTRO_NO_AUTH", "yes")
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while node.try_wait().unwrap().is_none() {
        if Instant::now() > deadline {
            node.kill().unwrap();
            panic!("the node did not stop");
        }
        sleep(Duration::from_millis(50)).await;
    }
    let output = node.wait_with_output().unwrap();
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success() && said.contains("holder name"), "{said}");
}

/// Once a newer stream of an agent is open, nothing more of the older one reaches the leader, and the older one's end
/// does not cut the agent off.
#[tokio::test(flavor = "multi_thread")]
async fn an_older_stream_of_an_agent_is_fenced_off_by_a_newer_one() {
    let Some(cluster) = Cluster::start("streams", &[]).await else { return };
    let addresses = cluster.addresses();
    put_flow(&addresses, flow("f", &ONE, None)).await;
    let older = FakeAgent::attach(&addresses, "twice", 10).await;
    let mut newer = FakeAgent::attach(&addresses, "twice", 10).await;
    // A `Renew` of an attempt the core does not know is answered with a `Kill` on the agent's current stream.
    let renew = |nonce| {
        let token = proto::Token { run: 1, task: 0, attempt: 1, nonce };
        FromAgent { message: Some(from_agent::Message::Renew(proto::Renew { token: Some(token), seq: nonce })) }
    };
    drop(older.to_core.send(renew(1)).await); // the server may have closed it already
    let heard = newer.next(Duration::from_secs(2)).await;
    assert!(heard.is_none(), "a message of the older stream reached the leader: {heard:?}");
    drop(older);
    sleep(Duration::from_millis(500)).await;
    trigger(&addresses, "f", "r").await;
    let assign = newer.next(Duration::from_secs(5)).await;
    let assigned = matches!(&assign, Some(proto::ToAgent { message: Some(to_agent::Message::Assign(_)), .. }));
    assert!(assigned, "the end of the older stream cut the agent off: {assign:?}");
    // The same message on the current stream does reach the leader.
    newer.to_core.send(renew(2)).await.unwrap();
    let kill = newer.next(Duration::from_secs(5)).await.unwrap();
    let token = proto::Token { run: 1, task: 0, attempt: 1, nonce: 2 };
    assert_eq!(kill.message, Some(to_agent::Message::Kill(token)));
}

/// The read that the node's loop waits for is under way when nothing passes any more, and its answer never comes.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_whose_read_of_the_journal_is_never_answered_leads_again() {
    let Some(mut cluster) = Cluster::start("unanswered", &[]).await else { return };
    put_flow(&cluster.addresses(), flow("f", &ONE, None)).await;
    let (_, epoch) = cluster.lease().await.unwrap();
    cluster.servers.iter_mut().for_each(cluster::Process::kill);
    // The node's first look at the journal waits for this, so it is under way for certain.
    let mut lock = cluster.db.begin().await.unwrap();
    sqlx::raw_sql("lock table fact in access exclusive mode").execute(&mut *lock).await.unwrap();
    let forwarder = Forwarder::start(address(&cluster.url)).await;
    cluster.url = forwarder.url(&cluster.url);
    cluster.servers[0] = cluster.server(0);
    let waits = "select count(*) from pg_stat_activity where wait_event_type = 'Lock' and application_name = 'ostro'
                 and datname = current_database()";
    let deadline = Instant::now() + Duration::from_secs(30);
    while cluster.count(waits).await == 0 {
        assert!(Instant::now() < deadline, "the node does not read the journal");
        sleep(Duration::from_millis(20)).await;
    }
    forwarder.fall_silent();
    let silent = Instant::now();
    lock.rollback().await.unwrap();
    assert_eq!(cluster.leader(epoch).await, (0, epoch + 1));
    // The wait for the answer is given up after 35 s, and each idle connection that is as dead costs 1 s.
    let (took, log) = (silent.elapsed(), cluster.log(0));
    println!("it led {took:?} after the silence");
    assert!(took < Duration::from_secs(50), "{took:?}\n{log}");
    assert!(log.contains("cannot read the journal") && log.contains("no answer within 35s"), "{log}");
}

/// A cluster with a flow `f`, one server whose database has vanished, and the one that leads, by their numbers. The
/// others have to be kept until the end: with them the database would come back, or refuse at once.
async fn without_its_database(name: &str) -> Option<(Cluster, usize, usize, (Forwarder, tokio::net::TcpListener))> {
    let mut cluster = Cluster::start(name, &[]).await?;
    put_flow(&cluster.addresses(), flow("f", &ONE, None)).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let (lost, url) = ((leader + 1) % 3, cluster.url.clone());
    let forwarder = Forwarder::start(address(&url)).await;
    cluster.servers[lost].kill();
    cluster.url = forwarder.url(&url);
    cluster.servers[lost] = cluster.server(lost);
    cluster.url = url;
    let deadline = Instant::now() + Duration::from_secs(30);
    while client_of(&cluster, lost).await.is_none() {
        assert!(Instant::now() < deadline, "the server does not start:\n{}", cluster.log(lost));
        sleep(Duration::from_millis(50)).await;
    }
    let nobody = forwarder.vanish().await;
    Some((cluster, lost, leader, (forwarder, nobody)))
}

/// Who leads, as this server says it.
async fn client_of(cluster: &Cluster, server: usize) -> Option<String> {
    let channel = tonic::transport::Endpoint::from_shared(cluster.addresses()[server].clone()).unwrap();
    let mut client = proto::control_client::ControlClient::new(channel.connect().await.ok()?);
    Some(client.leader(proto::LeaderRequest {}).await.ok()?.into_inner().address)
}

/// Whoever looks for the leader asks one server after the other, and may come to this one first.
#[tokio::test(flavor = "multi_thread")]
async fn a_standby_whose_database_vanished_says_soon_that_it_does_not_lead() {
    let Some((cluster, lost, _, _kept)) = without_its_database("vanished").await else { return };
    let at = &cluster.addresses()[lost];
    let soon = Duration::from_secs(3);
    let role = || proto::GrantRequest { subject: "group:g".into(), role: "viewer".into() };
    let (flow, key) = (|| "f".to_owned(), || "k".to_owned());
    for (what, refused) in [
        ("Trigger", {
            let request = proto::TriggerRequest { flow: flow(), key: key(), params_json: String::new() };
            timeout(soon, client(at).trigger(request)).await.map(|answer| answer.map(drop))
        }),
        ("SetPaused", {
            let request = proto::SetPausedRequest { flow: flow(), paused: true };
            timeout(soon, client(at).set_paused(request)).await.map(|answer| answer.map(drop))
        }),
        ("Grant", timeout(soon, client(at).grant(role())).await.map(|answer| answer.map(drop))),
        ("Cleanup", {
            let request = proto::CleanupRequest { dry_run: true, ..Default::default() };
            timeout(soon, client(at).cleanup(request)).await.map(|answer| answer.map(drop))
        }),
        ("Attach", {
            let (_silent, messages) = mpsc::channel::<FromAgent>(1);
            timeout(soon, client(at).attach(ReceiverStream::new(messages))).await.map(|answer| answer.map(drop))
        }),
    ] {
        let refused = refused.unwrap_or_else(|_| panic!("{what}: no answer")).unwrap_err();
        assert!(ostro_proto::is_standby(&refused), "{what}: {refused:?}");
    }
    // These two change nothing and are no refusal of a standby: any server answers them that can read.
    let who = timeout(soon, client(at).leader(proto::LeaderRequest {})).await.expect("Leader: no answer");
    assert_eq!(who.unwrap_err().code(), Code::Unavailable);
    let record = timeout(soon, client(at).get_audit(proto::GetAuditRequest::default())).await;
    assert_eq!(record.expect("GetAudit: no answer").unwrap_err().code(), Code::Unavailable);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_goes_on_from_a_server_whose_database_vanished() {
    let Some((cluster, lost, leader, _kept)) = without_its_database("vanished_command").await else { return };
    let servers = [lost, leader].map(|server| cluster.addresses()[server].clone()).join(",");
    for (arguments, says) in
        [(&["trigger", "f", "k"][..], "created"), (&["leader"], &cluster.addresses()[leader]), (&["audit"], "Trigger")]
    {
        let start = Instant::now();
        let env = [("OSTRO_SERVERS", servers.as_str())];
        let (succeeded, said) = command_within(Duration::from_secs(60), &cluster, &env, arguments);
        println!("{arguments:?} took {:?}", start.elapsed());
        assert!(succeeded && said.contains(says), "{arguments:?}: {said}");
        assert!(start.elapsed() < Duration::from_secs(5), "{arguments:?}: {:?}", start.elapsed());
    }
}

/// As a server in a region that is cut off: nothing refuses, and nothing answers. One address takes connections and
/// says nothing, the other does not even take them.
#[tokio::test(flavor = "multi_thread")]
async fn a_command_goes_on_from_an_address_that_never_answers() {
    let Some(cluster) = Cluster::start("cut_off", &[]).await else { return };
    put_flow(&cluster.addresses(), flow("f", &ONE, None)).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let full = tokio::net::TcpSocket::new_v4().unwrap();
    full.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let full = full.listen(1).unwrap();
    // Its queue has room for a few that nobody accepts. To the next one the system says nothing.
    let mut waiting = vec![];
    while let Ok(taken) =
        timeout(Duration::from_millis(500), tokio::net::TcpStream::connect(full.local_addr().unwrap())).await
    {
        waiting.push(taken.unwrap());
        assert!(waiting.len() < 1000, "it takes every connection");
    }
    for (key, listener) in [("silent", &silent), ("full", &full)] {
        let servers = format!("http://{},{}", listener.local_addr().unwrap(), cluster.addresses()[leader]);
        let start = Instant::now();
        let env = [("OSTRO_SERVERS", servers.as_str())];
        let (succeeded, said) = command_within(Duration::from_secs(20), &cluster, &env, &["trigger", "f", key]);
        println!("{key}: {:?}", start.elapsed());
        assert!(succeeded && said.contains("created"), "{key}: {said}");
        assert!(start.elapsed() < Duration::from_secs(8), "{key}: {:?}", start.elapsed());
    }
}

/// As a proxy does whose server is gone. Nothing was sent by then that changes anything.
#[tokio::test(flavor = "multi_thread")]
async fn a_command_goes_on_from_an_address_that_closes_the_connection() {
    let Some(cluster) = Cluster::start("closes", &[]).await else { return };
    put_flow(&cluster.addresses(), flow("f", &ONE, None)).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let servers = format!("http://{},{}", listener.local_addr().unwrap(), cluster.addresses()[leader]);
    let closes = tokio::spawn(async move {
        loop {
            drop(listener.accept().await.unwrap());
        }
    });
    let env = [("OSTRO_SERVERS", servers.as_str())];
    let (succeeded, said) = command_within(Duration::from_secs(20), &cluster, &env, &["trigger", "f", "k"]);
    assert!(succeeded && said.contains("created"), "{said}");
    closes.abort();
}

/// It was asked while it led, and its term is over before it knows that it cannot write. By then another leads.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_of_roles_at_a_leader_whose_database_vanished_goes_on_to_the_next_one() {
    let Some(mut cluster) = Cluster::start("vanished_leader", &[]).await else { return };
    put_flow(&cluster.addresses(), flow("f", &ONE, None)).await;
    let (_, epoch) = cluster.lease().await.unwrap();
    cluster.servers.iter_mut().for_each(cluster::Process::kill);
    let url = cluster.url.clone();
    let forwarder = Forwarder::start(address(&url)).await;
    cluster.url = forwarder.url(&url);
    cluster.servers[0] = cluster.server(0);
    cluster.url = url;
    let (_, epoch) = cluster.leader(epoch).await;
    for other in [1, 2] {
        cluster.servers[other] = cluster.server(other);
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    for server in 0..3 {
        while client_of(&cluster, server).await.is_none() {
            assert!(Instant::now() < deadline, "server {server} does not start:\n{}", cluster.log(server));
            sleep(Duration::from_millis(50)).await;
        }
    }
    assert_eq!(cluster.lease().await, Some((0, epoch)));
    let _nobody = forwarder.vanish().await;

    let asked = Instant::now();
    let at = &cluster.addresses()[0];
    let (mut grants, mut cleans) = (client(at), client(at));
    let grant = proto::GrantRequest { subject: "group:g".into(), role: "viewer".into() };
    let granted = tokio::spawn(async move { grants.grant(grant).await.map(drop) });
    let cleaned = tokio::spawn(async move { cleans.cleanup(proto::CleanupRequest::default()).await.map(drop) });
    let servers = cluster.addresses().join(",");
    let env = [("OSTRO_SERVERS", servers.as_str())];
    let arguments = ["grant", "group:data-eng", "viewer"];
    let (succeeded, said) = command_within(Duration::from_secs(60), &cluster, &env, &arguments);
    println!("the command took {:?}", asked.elapsed());
    for (what, refused) in [("Grant", granted), ("Cleanup", cleaned)] {
        let refused = refused.await.unwrap().unwrap_err();
        assert!(ostro_proto::is_standby(&refused), "{what}: {refused:?}");
    }
    assert!(succeeded, "{said}");
    let (next, _) = cluster.leader(epoch).await;
    assert_ne!(next, 0);
    let roles = client(&cluster.addresses()[next]).get_access(proto::GetAccessRequest {}).await.unwrap().into_inner();
    assert_eq!(roles.grants.iter().map(|grant| grant.subject.as_str()).collect::<Vec<_>>(), ["group:data-eng"]);
}
