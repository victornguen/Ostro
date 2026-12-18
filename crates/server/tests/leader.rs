//! How the active core holds up when its database, its agents or its operator misbehave. Real server processes on a
//! real Postgres; the agents are played by the test.
#![expect(clippy::unwrap_used, reason = "a failed setup step fails the test")]

mod cluster;

use std::time::{Duration, Instant};

use ostro_proto::control_client::ControlClient;
use ostro_proto::{
    FindRunsRequest, Finished, Heartbeat, PutDagRequest, Started, TaskKey, TriggerRequest, from_agent, to_agent,
};
use serde_json::json;
use tokio::time::sleep;
use tonic::Code;

use crate::cluster::{Cluster, FakeAgent, ask};

/// One task in `default_pool`, without retries.
async fn put_dag(cluster: &Cluster) {
    let task = json!({"id": "only", "after": [], "pool": "default_pool", "pool_slots": 1, "priority": 1, "retries": 0,
                      "retry_delay_ms": 0, "retry_backoff": 1.0, "max_retry_delay_ms": null});
    let graph = json!({"format": 1, "dag_id": "d", "file": "d.py", "worker_group": "default", "schedule": null,
                       "catchup": false, "start_ms": null, "end_ms": null, "max_active_runs": 10_000,
                       "max_active_tasks": 16, "tasks": [task]});
    let dag = PutDagRequest { graph_json: graph.to_string(), version: "v1".into() };
    ask(&cluster.addresses(), |mut client| {
        let dag = dag.clone();
        async move { client.put_dag(dag).await }
    })
    .await;
}

fn trigger_request(run_key: &str, conf_json: &str) -> TriggerRequest {
    TriggerRequest { dag_id: "d".into(), run_key: run_key.into(), logical_at: None, conf_json: conf_json.into() }
}

async fn trigger(cluster: &Cluster, run_key: &str) -> bool {
    let request = trigger_request(run_key, "");
    let reply = ask(&cluster.addresses(), |mut client| {
        let request = request.clone();
        async move { client.trigger(request).await }
    })
    .await;
    reply.into_inner().created
}

async fn client(cluster: &Cluster, node: usize) -> ControlClient<tonic::transport::Channel> {
    ControlClient::connect(cluster.addresses()[node].clone()).await.unwrap()
}

/// Reads that wait for the database take all connections of the gateway; the core must still renew its lease.
#[tokio::test(flavor = "multi_thread")]
async fn slow_reads_do_not_depose_the_active_core() {
    let Some(cluster) = Cluster::start("slow_reads", 0, &[]).await else { return };
    put_dag(&cluster).await;
    assert!(trigger(&cluster, "first").await);
    let (node, epoch) = cluster.lease().await;

    // Nothing writes now, so only the renewals of the lease need the database.
    let mut lock = cluster.db.begin().await.unwrap();
    sqlx::query("lock table run in access exclusive mode").execute(&mut *lock).await.unwrap();
    let until = Instant::now() + Duration::from_secs(15);
    let mut readers = tokio::task::JoinSet::new();
    for _ in 0..16 {
        let mut client = client(&cluster, node).await;
        readers.spawn(async move {
            while Instant::now() < until {
                let request =
                    FindRunsRequest { dag_id: "d".into(), run_keys: vec!["first".into()], ..Default::default() };
                drop(client.find_runs(request).await);
            }
        });
    }
    readers.join_all().await;
    lock.commit().await.unwrap();
    sleep(Duration::from_secs(2)).await;
    assert_eq!(
        cluster.lease().await,
        (node, epoch),
        "the core lost its lease to readers, see {}",
        cluster.directory.display()
    );
}

/// A trigger needs a read. If it fails, that trigger fails, and the core goes on.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_read_fails_one_trigger_and_not_the_core() {
    let Some(cluster) = Cluster::start("failed_read", 0, &[]).await else { return };
    put_dag(&cluster).await;
    assert!(trigger(&cluster, "first").await);
    let (node, epoch) = cluster.lease().await;

    let mut lock = cluster.db.begin().await.unwrap();
    sqlx::query("lock table run in access exclusive mode").execute(&mut *lock).await.unwrap();
    // The read gives up at the lock timeout of the core's connections.
    let status = client(&cluster, node).await.trigger(trigger_request("second", "")).await.unwrap_err();
    lock.commit().await.unwrap();
    assert_eq!(status.code(), Code::Unavailable, "{status}");
    assert_eq!(cluster.lease().await, (node, epoch), "the core stepped down, see {}", cluster.directory.display());
    assert!(trigger(&cluster, "second").await);
    assert_eq!(cluster.lease().await, (node, epoch));
}

/// Messages the core cannot use are answered or ignored: only a missing Hello ends the stream. Ending it would make the
/// agent reconnect and send the same message again, for ever.
#[tokio::test(flavor = "multi_thread")]
async fn a_malformed_message_from_an_agent_gets_an_answer() {
    let Some(cluster) = Cluster::start("malformed", 0, &[]).await else { return };
    put_dag(&cluster).await;
    let mut agent = FakeAgent::attach(&cluster.addresses(), "fake", 1).await;
    assert!(matches!(agent.next(Duration::from_secs(10)).await, Some(to_agent::Message::Heard(_))));

    agent.say(from_agent::Message::Started(Started { key: None, attempt: 7 })).await;
    let finished = Finished { key: None, attempt: 7, ..Default::default() };
    agent.say(from_agent::Message::Finished(finished)).await;
    let answer = agent.next(Duration::from_secs(10)).await;
    assert!(matches!(answer, Some(to_agent::Message::Rejected(ref a)) if a.attempt == 7), "{answer:?}");
    agent.say(from_agent::Message::Heartbeat(Heartbeat { seq: 2 })).await;
    let answer = agent.next(Duration::from_secs(10)).await;
    assert!(matches!(answer, Some(to_agent::Message::Heard(ref h)) if h.seq == 2), "{answer:?}");

    // A result without an outcome, say one that a newer agent knows: the attempt counts as failed.
    assert!(trigger(&cluster, "r").await);
    let Some(to_agent::Message::Start(start)) = agent.next(Duration::from_secs(10)).await else { panic!("no start") };
    let key = start.key.map(|key| TaskKey { run: key.run, task: key.task, map: key.map });
    agent.say(from_agent::Message::Finished(Finished { key, attempt: start.attempt, ..Default::default() })).await;
    let answer = agent.next(Duration::from_secs(10)).await;
    assert!(matches!(answer, Some(to_agent::Message::Accepted(ref a)) if a.attempt == start.attempt), "{answer:?}");
    let deadline = Instant::now() + Duration::from_secs(10);
    while cluster.count("select count(*) from task where state = 'failed'").await == 0 {
        assert!(Instant::now() < deadline, "the attempt did not fail");
        sleep(Duration::from_millis(50)).await;
    }
}

/// SIGTERM, as a supervisor sends it, ends the process cleanly.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_stops_cleanly_on_sigterm() {
    let Some(mut cluster) = Cluster::start("sigterm", 0, &[]).await else { return };
    put_dag(&cluster).await;
    let mut agent = FakeAgent::attach(&cluster.addresses(), "fake", 1).await;
    assert!(matches!(agent.next(Duration::from_secs(10)).await, Some(to_agent::Message::Heard(_))));
    let (node, _) = cluster.lease().await;
    cluster.servers[node].terminate();
    // So that it looks for the next core at once, and does not wait for heartbeats to go unanswered.
    assert!(agent.ends(Duration::from_secs(3)).await, "the agent's stream is still open");
    let status = cluster.servers[node].wait(Duration::from_secs(10));
    assert!(status.is_some_and(|status| status.success()), "{status:?}");
}

/// A node that starts during a rolling upgrade must not block the active core's commits with a migration.
#[tokio::test(flavor = "multi_thread")]
async fn a_starting_node_does_not_migrate_under_the_active_core() {
    let Some(mut cluster) = Cluster::start("migrate", 0, &[]).await else { return };
    put_dag(&cluster).await;
    assert!(trigger(&cluster, "first").await);
    let (node, epoch) = cluster.lease().await;
    // As if the new release added the last migration.
    sqlx::raw_sql("drop index run_by_date; delete from _sqlx_migrations where version = 2")
        .execute(&cluster.db)
        .await
        .unwrap();

    // A long transaction that writes to `run`: an index build has to wait for it, and the core's commits queue
    // behind the index build.
    let mut writer = cluster.db.begin().await.unwrap();
    sqlx::query("lock table run in row exclusive mode").execute(&mut *writer).await.unwrap();
    let standby = (node + 1) % 3;
    cluster.servers[standby].kill();
    cluster.servers[standby] = cluster.server(standby);
    sleep(Duration::from_secs(2)).await;
    let began = Instant::now();
    assert!(trigger(&cluster, "second").await);
    let took = began.elapsed();
    writer.commit().await.unwrap();
    assert!(took < Duration::from_secs(3), "a commit waited {took:?} for a migration");
    assert_eq!(cluster.lease().await, (node, epoch));

    // The next active core brings the schema up to date.
    cluster.servers[node].kill();
    assert!(trigger(&cluster, "third").await);
    let sql = "select count(*) from pg_indexes where indexname = 'run_by_date'";
    let deadline = Instant::now() + Duration::from_secs(30);
    while cluster.count(sql).await == 0 {
        assert!(Instant::now() < deadline, "the new core did not migrate");
        sleep(Duration::from_millis(100)).await;
    }
}

/// A batch the journal refuses comes back with every retry. The log names its rows, without their contents, and the
/// node does not take the lease back every second for ever.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_batch_is_logged_and_retried_slower_and_slower() {
    let Some(cluster) = Cluster::start("refused", 0, &[]).await else { return };
    put_dag(&cluster).await;
    assert!(trigger(&cluster, "first").await);
    let (_, epoch) = cluster.lease().await;
    sqlx::raw_sql(
        "create function refuse() returns trigger language plpgsql as $$
         begin raise exception 'refused for the test'; end $$;
         create trigger refuse before insert on run for each row when (new.run_key = 'poison') execute function refuse()",
    )
    .execute(&cluster.db)
    .await
    .unwrap();

    let request = trigger_request("poison", r#"{"password": "do-not-log-me"}"#);
    let until = Instant::now() + Duration::from_secs(20);
    while Instant::now() < until {
        for address in cluster.addresses() {
            if let Ok(mut client) = ControlClient::connect(address).await {
                drop(client.trigger(request.clone()).await);
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    let (_, last) = cluster.lease().await;
    let logs: String = (0..3)
        .map(|node| std::fs::read_to_string(cluster.directory.join(format!("server{node}.log"))).unwrap())
        .collect();
    assert!(!logs.contains("do-not-log-me"), "a value got into the log");
    assert!(logs.contains("poison"), "the log does not say which rows were refused");
    // Every takeover bumps the epoch. A retry each second would make about 20.
    assert!(last - epoch <= 8, "{} takeovers in 20 s", last - epoch);
}
