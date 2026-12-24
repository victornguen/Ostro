//! What the console needs of the nodes, asked of real processes.
#![allow(clippy::unwrap_used, clippy::panic)]

mod cluster;

use ostro_proto::v2::{AgentInfo, GetAgentsRequest};
use tokio::time::{Duration, Instant, sleep};

use crate::cluster::{Cluster, FakeAgent, client};

/// Agents are not journaled: the leader tells them, and a standby refuses, naming the leader.
#[tokio::test(flavor = "multi_thread")]
async fn only_the_leader_tells_its_agents() {
    let Some(cluster) = Cluster::start("agents", &[]).await else { return };
    let addresses = cluster.addresses();
    let agent = FakeAgent::attach(&addresses, "fake", 3).await;
    let (leader, epoch) = cluster.lease().await.unwrap();
    let told = async || client(&addresses[leader]).get_agents(GetAgentsRequest {}).await.unwrap().into_inner();
    let deadline = Instant::now() + Duration::from_secs(10);
    let until = async |connected: bool| loop {
        let answer = told().await;
        if answer.agents.first().is_some_and(|agent| agent.connected == connected) {
            return answer;
        }
        assert!(Instant::now() < deadline, "{answer:?}");
        sleep(Duration::from_millis(20)).await;
    };
    let answer = until(true).await;
    let since_ms = answer.agents[0].since_ms;
    let expected = AgentInfo { name: "fake".into(), pool: "p".into(), capacity: 3, connected: true, since_ms };
    assert_eq!((answer.epoch, &answer.agents[..]), (epoch, &[expected][..]));
    assert!(since_ms > 0);
    drop(agent);
    assert!(until(false).await.agents[0].since_ms >= since_ms, "since its connection broke");

    for standby in (0..3).filter(|&node| node != leader) {
        let refused = loop {
            let refused = client(&addresses[standby]).get_agents(GetAgentsRequest {}).await.unwrap_err();
            // The kit does not wait for every node to listen.
            if ostro_proto::is_standby(&refused) {
                break refused;
            }
            assert!(Instant::now() < deadline, "{refused}");
            sleep(Duration::from_millis(20)).await;
        };
        assert_eq!(refused.metadata().get(ostro_proto::LEADER).unwrap(), addresses[leader].as_str());
    }
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}
