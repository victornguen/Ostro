//! A measurement, not a check: empty tasks of the Python SDK arriving at a steady rate and started by real agents (the
//! agent binary with its runner host, as `python.rs` starts one), and the time from ready to the function's first
//! line. Does nothing unless REAL_RATE is set (tasks per second). REAL_SECONDS (30), REAL_AGENTS (1) and REAL_CAPACITY
//! (50, each) shape it. Tasks come in runs of the `fan` flow, 50 that become ready together. Needs TEST_DATABASE_URL
//! and OSTRO_TEST_PYTHON. It asserts that every task ran once and every run succeeded, not a rate.
#![allow(clippy::unwrap_used, clippy::panic, clippy::print_stdout)]

mod cluster;

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use ostro_core::fact::{Fact, RunEnd};
use tokio::time::{Instant, sleep, sleep_until};

use crate::cluster::{
    Cluster, RealAgent, clock_offset, compile, ends, percentiles, put_flow, set_limit, skip, test_python, trigger_with,
};

const MODULE: &str = "tests.flows.end_to_end";
const POOL: &str = "e2e";
/// Tasks of one run of `fan`.
const WIDTH: u32 = 50;

fn setting(name: &str, default: u32) -> u32 {
    std::env::var(name).map_or(default, |text| text.parse().unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn start_rate() {
    let rate = setting("REAL_RATE", 0);
    if rate == 0 {
        eprintln!("SKIPPED: REAL_RATE is not set");
        return;
    }
    let (seconds, count, capacity) =
        (setting("REAL_SECONDS", 30), setting("REAL_AGENTS", 1), setting("REAL_CAPACITY", 50));
    let Some(python) = test_python() else { return };
    if std::env::var_os("TEST_DATABASE_URL").is_none() {
        skip("TEST_DATABASE_URL is not set");
        return;
    }
    let Some(cluster) = Cluster::start("rate", &[]).await else { return };
    let addresses = cluster.addresses();
    let (flows, limits) = compile(&python, MODULE, POOL, &cluster.directory.join("ir"));
    for (limit, capacity) in limits {
        set_limit(&addresses, &limit, capacity).await;
    }
    // Runs never wait for each other: what is measured starts at `TaskReady`, and a queued run is not ready yet.
    let mut fan: serde_json::Value = serde_json::from_str(&flows["fan"]).unwrap();
    fan["max_active_runs"] = 100_000.into();
    put_flow(&addresses, fan.to_string()).await;
    let grace = Duration::from_secs(1);
    let mut agents: Vec<RealAgent> = (0..count)
        .map(|n| RealAgent::start_as(&cluster, &format!("real{n}"), &python, MODULE, POOL, capacity, grace, &[]))
        .collect();
    // The agents connect and their runner hosts import the module: the workers are warm when the first run comes.
    sleep(Duration::from_secs(3)).await;
    let (offset, uncertainty) = clock_offset(&cluster).await;

    let runs = (rate * seconds / WIDTH).max(1);
    let pause = Duration::from_secs_f64(f64::from(WIDTH) / f64::from(rate));
    let began = Instant::now();
    let mut triggers = tokio::task::JoinSet::new();
    for run in 0..runs {
        sleep_until(began + pause * run).await;
        let addresses = addresses.clone();
        triggers.spawn(async move { trigger_with(&addresses, "fan", &format!("r{run}"), r#"{"n": 1}"#).await.run });
    }
    let asked_for = began.elapsed();
    let ids = triggers.join_all().await;
    let deadline = Instant::now() + Duration::from_secs(300);
    let journal = loop {
        let journal = cluster.journal().await;
        if ids.iter().all(|run| ends(&journal).contains_key(run)) {
            break journal;
        }
        for agent in &mut agents {
            agent.check_alive();
        }
        assert!(Instant::now() < deadline, "runs are stuck, see {}", cluster.directory.display());
        sleep(Duration::from_secs(1)).await;
    };

    let ended = ends(&journal);
    let failed: Vec<_> = ids.iter().filter(|run| ended[run] != RunEnd::Succeeded).collect();
    assert!(failed.is_empty(), "runs did not succeed: {failed:?}, see {}", cluster.directory.display());
    let (mut ready, mut running, mut keys) = (HashMap::new(), HashMap::new(), HashMap::new());
    let flow = journal.iter().rev().find_map(|(_, fact)| match fact {
        Fact::FlowRegistered { flow, .. } if flow.id() == "fan" => Some(flow.clone()),
        _ => None,
    });
    let flow = flow.unwrap();
    for (_, fact) in &journal {
        match fact {
            Fact::TaskReady { at, run, task } => drop(ready.insert((*run, *task), *at)),
            Fact::TaskRunning { at, run, task } => drop(running.insert((*run, *task), *at)),
            Fact::RunCreated { run, flow, key, generation, .. } => {
                keys.insert(format!("{flow}/{key}/{generation}"), *run);
            }
            _ => {}
        }
    }
    let stamps: Vec<_> =
        agents.iter().flat_map(RealAgent::stamps).filter(|stamp| stamp.what == "warm").collect::<Vec<_>>();
    let total = runs * WIDTH;
    let once: HashSet<&str> = stamps.iter().map(|stamp| stamp.idempotency_key.as_str()).collect();
    assert_eq!((stamps.len(), once.len()), (total as usize, total as usize), "a task ran twice or not at all");
    let (mut to_running, mut from_running, mut from_ready) = (vec![], vec![], vec![]);
    for stamp in &stamps {
        let (prefix, task) = stamp.idempotency_key.rsplit_once('/').unwrap();
        let at = (keys[prefix], flow.position(task).unwrap());
        // The function's first line, on the database's clock.
        let line = stamp.wall_ns as f64 / 1e6 + offset;
        to_running.push((running[&at] - ready[&at]) as f64);
        from_running.push(line - running[&at] as f64);
        from_ready.push(line - ready[&at] as f64);
    }
    let lines = stamps.iter().map(|stamp| stamp.wall_ns as f64 / 1e9);
    let (first, last) = lines.fold((f64::MAX, f64::MIN), |(low, high), at| (low.min(at), high.max(at)));
    let profile = if cfg!(debug_assertions) { "debug" } else { "release" };
    println!("{profile} build; {count} agents of capacity {capacity}; {runs} runs of {WIDTH} tasks: {total} tasks");
    println!(
        "asked for {rate}/s: triggered {:.0}/s; first to last first line: {:.0} tasks started per second",
        f64::from(total) / (asked_for + pause).as_secs_f64(),
        f64::from(total) / (last - first)
    );
    println!("clock offset database - machine {offset:.1} ms, read within {uncertainty:.1} ms");
    println!("ms from TaskReady to TaskRunning, by the core's clock: {}", percentiles(to_running));
    println!("ms from TaskRunning to the function's first line: {}", percentiles(from_running));
    println!("ms from TaskReady to the function's first line: {}", percentiles(from_ready));
    for agent in agents {
        let left = agent.stop();
        assert!(left.is_empty(), "left running: {left:?}");
    }
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}
