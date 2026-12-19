//! Standbys fold the journal: they end up with the leader's state, a restarted one from a snapshot, and one that
//! meets a fact or a snapshot it does not understand stops instead of folding past it.
#![allow(clippy::unwrap_used, clippy::panic)]

mod cluster;

use std::time::Duration;

use ostro_core::state::State;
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

/// What the leader reports is the fold of the journal up to the seq it names, even while outputs decided after the
/// question join the batch the answer waits for.
#[tokio::test(flavor = "multi_thread")]
async fn the_leaders_state_is_the_fold_of_the_journal_at_the_seq_it_names() {
    let Some(cluster) = Cluster::start("state_seq", &[]).await else { return };
    let addresses = cluster.addresses();
    let tasks: [(&str, &[&str]); 3] = [("a", &[]), ("b", &["a"]), ("c", &["a"])];
    put_flow(&addresses, flow("f", &tasks, None)).await;
    let _agent = TestAgent::start("agent", 10, addresses.clone(), |_: &_| Duration::from_millis(5), cluster.db.clone());
    let (leader, _) = cluster.lease().await.unwrap();
    let load = tokio::spawn(async move {
        for number in 0..100 {
            trigger(&addresses, "f", &format!("run{number}")).await;
        }
    });
    let mut answers = Vec::new();
    while !load.is_finished() {
        answers.push(state(&cluster, leader).await.unwrap());
    }
    load.await.unwrap();
    let journal = cluster.journal().await;
    let (mut folded, mut facts) = (State::default(), journal.iter().peekable());
    for answer in &answers {
        while let Some((_, fact)) = facts.next_if(|(seq, _)| *seq <= answer.seq) {
            folded.fold(fact).unwrap();
        }
        let expected = serde_json::to_string(&folded).unwrap();
        assert_eq!(answer.state_json, expected, "the state the leader gave as of seq {} is another", answer.seq);
    }
    println!("{} answers checked against {} facts", answers.len(), journal.len());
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

/// A fact of a newer binary appears in the journal: every node stops folding there and none leads after it. Each
/// fact is `(kind, payload)`, and the log must say `why`.
async fn a_standby_stops_at(name: &str, kind: &str, payload: &str, why: &str) {
    let Some(cluster) = Cluster::start(name, &[]).await else { return };
    let addresses = cluster.addresses();
    let tasks: [(&str, &[&str]); 1] = [("a", &[])];
    put_flow(&addresses, flow("f", &tasks, None)).await;
    trigger(&addresses, "f", "first").await;
    let (_, epoch) = cluster.lease().await.unwrap();

    let mut batch = cluster.db.begin().await.unwrap();
    let sql = "update core_lease set last_seq = last_seq + 1 returning last_seq";
    let seq: i64 = sqlx::query_scalar(sql).fetch_one(&mut *batch).await.unwrap();
    let sql = "insert into fact (shard, seq, at, kind, payload) values (0, $1, now(), $2, $3)";
    sqlx::query(sql).bind(seq).bind(kind).bind(payload.as_bytes()).execute(&mut *batch).await.unwrap();
    batch.commit().await.unwrap();

    // The leader's next batch finds the journal moved, it steps down and rebuilds; the lease ends within 5 s.
    sleep(Duration::from_secs(12)).await;
    assert_eq!(cluster.lease().await, None, "someone leads past a fact it cannot fold");
    for node in 0..3 {
        let log = cluster.log(node);
        assert!(log.contains("will not lead") && log.contains(why), "{log}");
        let after = log.rsplit_once("will not lead").unwrap().1;
        assert!(!after.contains("leading"), "node {node} led after the fault: {log}");
    }
    let sql = "select epoch from core_lease";
    let now: i64 = sqlx::query_scalar(sql).fetch_one(&cluster.db).await.unwrap();
    // A node that took the lease before it read the fact stops at the same fact, and never decides.
    assert!(now <= epoch + 1, "{now} takeovers after epoch {epoch}");
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_standby_that_meets_an_unknown_fact_kind_stops_and_never_leads() {
    a_standby_stops_at("unknown_kind", "from_a_newer_binary", "{}", "unknown fact kind `from_a_newer_binary`").await;
}

/// A newer binary enabled a feature this one does not know: what follows may be written in a form it cannot read.
#[tokio::test(flavor = "multi_thread")]
async fn a_standby_that_meets_an_unknown_feature_stops_and_never_leads() {
    let at = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() + 60_000;
    let payload = format!(r#"{{"kind":"feature_enabled","at":{at},"feature":"from-a-newer-binary"}}"#);
    a_standby_stops_at("unknown_feature", "feature_enabled", &payload, "unknown variant `from-a-newer-binary`").await;
}

/// The latest snapshot was written by a newer binary and holds what this one does not know. Every node that starts
/// from it stops and never asks for the lease: none drops what it does not know, and none falls back to an older
/// snapshot to fold past it. `change` makes the newer snapshot, and the log must say `why`.
async fn a_node_stops_at_a_snapshot(name: &str, change: impl Fn(&mut serde_json::Value), why: &str) {
    let Some(mut cluster) = Cluster::start(name, &[("OSTRO_SNAPSHOT_SECS", "1")]).await else {
        return;
    };
    let addresses = cluster.addresses();
    let tasks: [(&str, &[&str]); 1] = [("a", &[])];
    put_flow(&addresses, flow("f", &tasks, None)).await;
    let latest = "select coalesce(max(seq), 0) from snapshot";
    let deadline = Instant::now() + Duration::from_secs(30);
    // Two snapshots, so that an older one is there to fall back to.
    for step in 0..2 {
        if step == 1 {
            trigger(&addresses, "f", "first").await;
        }
        while cluster.count(latest).await < cluster.last_seq().await {
            assert!(Instant::now() < deadline, "no snapshot was written");
            sleep(Duration::from_millis(100)).await;
        }
    }
    assert!(cluster.count("select count(*) from snapshot").await >= 2);
    for node in 0..3 {
        cluster.servers[node].kill();
        std::fs::remove_file(cluster.directory.join(format!("server{node}.log"))).unwrap();
    }
    let epoch: i64 = sqlx::query_scalar("select epoch from core_lease").fetch_one(&cluster.db).await.unwrap();

    let sql = "select seq, body from snapshot order by seq desc limit 1";
    let (seq, body): (i64, Vec<u8>) = sqlx::query_as(sql).fetch_one(&cluster.db).await.unwrap();
    let mut newer: serde_json::Value = serde_json::from_slice(&body).unwrap();
    change(&mut newer);
    let sql = "update snapshot set body = $1 where seq = $2";
    sqlx::query(sql).bind(serde_json::to_vec(&newer).unwrap()).bind(seq).execute(&cluster.db).await.unwrap();
    for node in 0..3 {
        cluster.servers[node] = cluster.server(node);
    }

    // The old lease runs out within 5 s; a node that could lead would have taken it by then.
    sleep(Duration::from_secs(12)).await;
    assert_eq!(cluster.lease().await, None, "someone leads from a snapshot it cannot read");
    let now: i64 = sqlx::query_scalar("select epoch from core_lease").fetch_one(&cluster.db).await.unwrap();
    assert_eq!(now, epoch, "a node took the lease");
    for node in 0..3 {
        let log = cluster.log(node);
        let refused = format!("the snapshot at seq {seq} cannot be read");
        assert!(log.contains("will not lead") && log.contains(&refused), "{log}");
        assert!(log.contains(why), "{log}");
        assert!(!log.contains("took the lease") && !log.contains("loaded the snapshot"), "{log}");
    }
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_meets_a_snapshot_with_an_unknown_field_stops_and_never_leads() {
    let change = |snapshot: &mut serde_json::Value| {
        snapshot.as_object_mut().unwrap().insert("from_a_newer_binary".into(), serde_json::json!(true));
    };
    a_node_stops_at_a_snapshot("unknown_snapshot_field", change, "unknown field `from_a_newer_binary`").await;
}

/// The snapshot of a newer binary that enabled a feature this one does not know.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_meets_a_snapshot_with_an_unknown_feature_stops_and_never_leads() {
    let change = |snapshot: &mut serde_json::Value| {
        snapshot.as_object_mut().unwrap().insert("features".into(), serde_json::json!(["from-a-newer-binary"]));
    };
    a_node_stops_at_a_snapshot("unknown_snapshot_feature", change, "unknown variant `from-a-newer-binary`").await;
}
