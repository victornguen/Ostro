//! Standbys fold the journal: they end up with the leader's state, a restarted one from a snapshot, and one that
//! meets a fact it does not understand stops instead of folding past it.
#![allow(clippy::unwrap_used, clippy::panic)]

mod cluster;

use std::time::Duration;

use ostro_proto::v2::{GetStateReply, GetStateRequest};
use tokio::time::{Instant, sleep};

use crate::cluster::{Cluster, TestAgent, client, ends, flow, put_flow, set_limit, trigger};

async fn state(cluster: &Cluster, node: usize) -> Option<GetStateReply> {
    let reply = client(&cluster.addresses()[node]).get_state(GetStateRequest {}).await;
    reply.ok().map(tonic::Response::into_inner)
}

/// Waits until the node has folded exactly up to `seq`.
async fn state_at(cluster: &Cluster, node: usize, seq: i64) -> GetStateReply {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(reply) = state(cluster, node).await
            && reply.seq == seq
        {
            return reply;
        }
        assert!(Instant::now() < deadline, "node {node} never reached seq {seq}");
        sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn inv4_standbys_and_a_restarted_node_fold_to_the_leaders_state() {
    let Some(mut cluster) = Cluster::start("replicas", &[("OSTRO_SNAPSHOT_SECS", "1")]).await else { return };
    let addresses = cluster.addresses();
    set_limit(&addresses, "shared", 4).await;
    let tasks: [(&str, &[&str]); 3] = [("a", &[]), ("b", &["a"]), ("c", &["a"])];
    put_flow(&addresses, flow("f", &tasks, Some("shared"))).await;
    let agent = TestAgent::start("agent", 10, addresses.clone(), |_: &_| Duration::from_millis(20), cluster.db.clone());
    let mut runs = Vec::new();
    for number in 0..30 {
        runs.push(trigger(&addresses, "f", &format!("run{number}")).await.run);
    }
    // One left unfinished, so that the states hold a run with tasks in flight.
    let tasks: [(&str, &[&str]); 1] = [("never", &[])];
    put_flow(&addresses, flow("g", &tasks, Some("missing"))).await;
    trigger(&addresses, "g", "waits").await;
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let ends = ends(&cluster.journal().await);
        if runs.iter().all(|run| ends.contains_key(run)) {
            break;
        }
        assert!(Instant::now() < deadline, "runs are stuck");
        sleep(Duration::from_millis(200)).await;
    }
    drop(agent);

    let (leader, _) = cluster.lease().await.unwrap();
    let expected = state(&cluster, leader).await.unwrap();
    assert_eq!(expected.seq, cluster.last_seq().await, "the leader's answer is the committed state");
    for node in (0..3).filter(|&node| node != leader) {
        let folded = state_at(&cluster, node, expected.seq).await;
        assert_eq!(folded.state_json, expected.state_json, "invariant 4: node {node} folded another state");
    }

    // A restarted node starts from the latest snapshot, which covers the journal by now.
    let standby = (leader + 1) % 3;
    let snapshot = "select coalesce(max(seq), 0) from snapshot";
    while cluster.count(snapshot).await < expected.seq {
        assert!(Instant::now() < deadline, "no snapshot was written");
        sleep(Duration::from_millis(100)).await;
    }
    cluster.servers[standby].kill();
    std::fs::remove_file(cluster.directory.join(format!("server{standby}.log"))).unwrap();
    cluster.servers[standby] = cluster.server(standby);
    let restored = state_at(&cluster, standby, expected.seq).await;
    assert_eq!(restored.state_json, expected.state_json, "invariant 4: the snapshot restored another state");
    let log = cluster.log(standby);
    assert!(log.contains(&format!("seq={} ", expected.seq)) && log.contains("loaded the snapshot"), "{log}");
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

/// A fact kind of a newer binary appears in the journal. Every node stops folding there and none leads after it.
#[tokio::test(flavor = "multi_thread")]
async fn a_standby_that_meets_an_unknown_fact_kind_stops_and_never_leads() {
    let Some(cluster) = Cluster::start("unknown_kind", &[]).await else { return };
    let addresses = cluster.addresses();
    let tasks: [(&str, &[&str]); 1] = [("a", &[])];
    put_flow(&addresses, flow("f", &tasks, None)).await;
    trigger(&addresses, "f", "first").await;
    let (_, epoch) = cluster.lease().await.unwrap();

    let mut batch = cluster.db.begin().await.unwrap();
    let sql = "update core_lease set last_seq = last_seq + 1 returning last_seq";
    let seq: i64 = sqlx::query_scalar(sql).fetch_one(&mut *batch).await.unwrap();
    let sql = "insert into fact (shard, seq, at, kind, payload) values (0, $1, now(), 'from_a_newer_binary', '{}')";
    sqlx::query(sql).bind(seq).execute(&mut *batch).await.unwrap();
    batch.commit().await.unwrap();

    // The leader's next batch finds the journal moved, it steps down and rebuilds; the lease ends within 5 s.
    sleep(Duration::from_secs(12)).await;
    assert_eq!(cluster.lease().await, None, "someone leads past a fact it cannot fold");
    for node in 0..3 {
        let log = cluster.log(node);
        assert!(log.contains("will not lead") && log.contains("unknown fact kind `from_a_newer_binary`"), "{log}");
        let after = log.rsplit_once("will not lead").unwrap().1;
        assert!(!after.contains("leading"), "node {node} led after the fault: {log}");
    }
    let sql = "select epoch from core_lease";
    let now: i64 = sqlx::query_scalar(sql).fetch_one(&cluster.db).await.unwrap();
    // A node that took the lease before it read the fact stops at the same fact, and never decides.
    assert!(now <= epoch + 1, "{now} takeovers after epoch {epoch}");
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}
