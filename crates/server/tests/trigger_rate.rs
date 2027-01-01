//! A measurement, not a check: how many `Trigger` calls of distinct keys one server answers in a second, and how long
//! each takes. Does nothing unless TRIGGER_RUNS is set (how many calls). TRIGGER_CONNECTIONS (64) and
//! TRIGGER_IN_FLIGHT (1, calls at once on each connection) shape it, and TRIGGER_SERVER names another build of
//! `ostro-server` to ask, so that two can be compared. There is no agent: no task starts.
#![allow(clippy::unwrap_used, clippy::panic, clippy::print_stdout)]

mod cluster;

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use ostro_proto::v2::TriggerRequest;
use tokio::time::Instant;

use crate::cluster::{ADMINS, Cluster, SERVER, SERVER_NAME, Tokens, admin_url, client, done, flow, from};

fn setting(name: &str, default: u32) -> u32 {
    std::env::var(name).map_or(default, |text| text.parse().unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn trigger_rate() {
    let calls = setting("TRIGGER_RUNS", 0);
    if calls == 0 {
        eprintln!("SKIPPED: TRIGGER_RUNS is not set");
        return;
    }
    let (connections, in_flight) = (setting("TRIGGER_CONNECTIONS", 64), setting("TRIGGER_IN_FLIGHT", 1));
    let binary = std::env::var("TRIGGER_SERVER").unwrap_or_else(|_| SERVER.into());
    let Some(admin) = admin_url() else { return };
    let tokens = Tokens::with("trigger_rate", &[("alice", &["data-eng"])]);
    let env = [("OSTRO_TOKENS", tokens.file.to_str().unwrap()), ("OSTRO_TOKEN", tokens.of(SERVER_NAME)), ADMINS];
    let mut cluster = Cluster::start_on(&admin, &binary, "trigger_rate", &env).await;
    cluster.servers.truncate(1); // no follower reads beside it
    let file = cluster.directory.join("f.json");
    std::fs::write(&file, flow("f", &[("a", &[])], None)).unwrap();
    done(&cluster, tokens.of("alice"), &["put-flow", file.to_str().unwrap()]).await;

    let (next, token) = (Arc::new(AtomicU32::new(0)), Arc::new(tokens.of("alice").to_owned()));
    // None begins before all are connected, and the time counts from there.
    let start = Arc::new(tokio::sync::Barrier::new((connections * in_flight + 1) as usize));
    let mut callers = tokio::task::JoinSet::new();
    for _ in 0..connections {
        let mut connected = client(&cluster.addresses()[0]);
        connected.leader(from(&token, ostro_proto::v2::LeaderRequest {})).await.unwrap();
        for _ in 0..in_flight {
            let (mut client, next, token, start) = (connected.clone(), next.clone(), token.clone(), start.clone());
            callers.spawn(async move {
                let mut took = vec![];
                start.wait().await;
                loop {
                    let number = next.fetch_add(1, Ordering::Relaxed);
                    if number >= calls {
                        return took;
                    }
                    let request = TriggerRequest { flow: "f".into(), key: format!("k{number}"), ..Default::default() };
                    let asked = Instant::now();
                    let answer = client.trigger(from(&token, request)).await.unwrap().into_inner();
                    took.push(asked.elapsed().as_secs_f64() * 1e3);
                    assert!(!answer.existed);
                }
            });
        }
    }
    start.wait().await;
    let began = Instant::now();
    let mut took = callers.join_all().await.concat();
    let seconds = began.elapsed().as_secs_f64();
    took.sort_by(f64::total_cmp);
    let at = |share: f64| took[((took.len() - 1) as f64 * share) as usize];
    assert_eq!(cluster.count("select count(*) from run_key").await, i64::from(calls));
    let rows = if cluster.count("select count(*) from pg_class where relname = 'audit'").await == 1 {
        cluster.count("select count(*) from audit where action = 'Trigger'").await
    } else {
        0
    };
    println!(
        "{calls} calls, {connections} connections, {in_flight} at once on each: {:.0}/s, p50 {:.2} ms, p95 {:.2} ms, \
         max {:.1} ms; {rows} audit rows, the database has {} bytes",
        f64::from(calls) / seconds,
        at(0.5),
        at(0.95),
        at(1.0),
        cluster.count("select pg_database_size(current_database())").await
    );
}
