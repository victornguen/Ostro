//! How the leader holds up when its database, its agents or its clients misbehave. Real server processes on a real
//! Postgres; the agents are played by the test.
#![allow(clippy::unwrap_used, clippy::panic)]

mod cluster;

use std::time::Duration;

use ostro_proto::v2::{self as proto, from_agent, to_agent};
use tokio::time::{Instant, sleep};
use tonic::Code;

use crate::cluster::{Cluster, FakeAgent, TestAgent, ask, client, flow, put_flow, trigger};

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
    agent.say(from_agent::Message::Accepted(token)).await;
    let start = agent.next(Duration::from_secs(5)).await.unwrap();
    assert_eq!(start.message, Some(to_agent::Message::Start(token)));
    let sql = "select count(*) from fact where kind = 'task_running'";
    assert_eq!(cluster.count(sql).await, 1, "Start left before its TaskRunning was in the journal");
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
    agent.say(from_agent::Message::Renew(wide)).await;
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
    assert!(missing.code() == Code::NotFound && missing.message().contains("history is not built"), "{missing}");
    let unknown = proto::TriggerRequest { flow: "nope".into(), key: "k".into(), params_json: String::new() };
    assert_eq!(leader_client.trigger(unknown).await.unwrap_err().code(), Code::NotFound);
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

/// A node that starts during a rolling upgrade must not migrate under the leader; the next leader does.
#[tokio::test(flavor = "multi_thread")]
async fn a_starting_node_does_not_migrate_under_the_leader() {
    let Some(mut cluster) = Cluster::start("migrate", &[]).await else { return };
    let addresses = cluster.addresses();
    put_flow(&addresses, flow("f", &ONE, None)).await;
    let (leader, epoch) = cluster.lease().await.unwrap();
    // As if the new release added the last migration, which replaces a function and may be run again.
    let last = "select count(*) from _sqlx_migrations where version = 6";
    sqlx::query("delete from _sqlx_migrations where version = 6").execute(&cluster.db).await.unwrap();
    let standby = (leader + 1) % 3;
    cluster.servers[standby].kill();
    cluster.servers[standby] = cluster.server(standby);
    sleep(Duration::from_secs(2)).await;
    assert_eq!(cluster.count(last).await, 0, "a standby migrated");
    assert_eq!(cluster.lease().await, Some((leader, epoch)));

    cluster.servers[leader].kill();
    cluster.leader(epoch).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    while cluster.count(last).await == 0 {
        assert!(Instant::now() < deadline, "the next leader did not migrate");
        sleep(Duration::from_millis(100)).await;
    }
}
