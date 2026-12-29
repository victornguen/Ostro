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
    Cluster, FakeAgent, TestAgent, ask, client, enable_feature, flow, put_flow, trigger, trigger_with,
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

async fn applied(db: &sqlx::PgPool, version: i64) -> i64 {
    sqlx::query_scalar("select count(*) from _sqlx_migrations where version = $1")
        .bind(version)
        .fetch_one(db)
        .await
        .unwrap()
}

/// A node that starts during a rolling upgrade must not migrate under the leader; the next leader does.
#[tokio::test(flavor = "multi_thread")]
async fn a_starting_node_does_not_migrate_under_the_leader() {
    let Some(mut cluster) = Cluster::start("migrate", &[]).await else { return };
    let addresses = cluster.addresses();
    put_flow(&addresses, flow("f", &ONE, None)).await;
    let (leader, epoch) = cluster.lease().await.unwrap();
    // As if the new release added the last migration, which may be run again: the schema file is written that way,
    // and so must every later one be.
    let last: i64 =
        sqlx::query_scalar("select max(version) from _sqlx_migrations").fetch_one(&cluster.db).await.unwrap();
    sqlx::query("delete from _sqlx_migrations where version = $1").bind(last).execute(&cluster.db).await.unwrap();
    let standby = (leader + 1) % 3;
    cluster.servers[standby].kill();
    cluster.servers[standby] = cluster.server(standby);
    sleep(Duration::from_secs(2)).await;
    assert_eq!(applied(&cluster.db, last).await, 0, "a standby migrated");
    assert_eq!(cluster.lease().await, Some((leader, epoch)));

    cluster.servers[leader].kill();
    cluster.leader(epoch).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    while applied(&cluster.db, last).await == 0 {
        assert!(Instant::now() < deadline, "the next leader did not migrate");
        sleep(Duration::from_millis(100)).await;
    }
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
        let sent = unread.to_core.send(FromAgent { message: Some(from_agent::Message::Renew(renew)) }).await;
        let cut = |log: String| log.lines().any(|line| line.contains("connection lost") && line.contains("unread"));
        if sent.is_err() || (nonce % 1000 == 0 && cut(cluster.log(leader))) {
            break;
        }
        assert!(Instant::now() < deadline, "the agent that does not read was never cut off");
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
