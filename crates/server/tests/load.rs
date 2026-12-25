//! A smoke measurement, not a check: starts per second, and the time from "ready" to "user code running" for empty
//! tasks. Does nothing unless LOAD_RATE is set (tasks per second). LOAD_SECONDS (30), LOAD_AGENTS (2),
//! LOAD_CAPACITY (500) and LOAD_WIDTH (50, tasks per run) shape it. The agents are played by the test, in its process.
//! With OSTRO_HISTORY_URL, an empty database that the caller makes and drops, the servers also write run history there.
#![allow(clippy::unwrap_used, clippy::panic, clippy::print_stdout)]

mod cluster;

use std::collections::HashMap;
use std::time::Duration;

use ostro_core::fact::Fact;
use sqlx::PgPool;
use tokio::time::{Instant, sleep, sleep_until};

use crate::cluster::{Cluster, TestAgent, ends, flow, history_seq, percentiles, put_flow, trigger};

fn setting(name: &str, default: u32) -> u32 {
    std::env::var(name).map_or(default, |text| text.parse().unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn load() {
    let rate = setting("LOAD_RATE", 0);
    if rate == 0 {
        eprintln!("SKIPPED: LOAD_RATE is not set");
        return;
    }
    let (seconds, width) = (setting("LOAD_SECONDS", 30), setting("LOAD_WIDTH", 50));
    let history = std::env::var("OSTRO_HISTORY_URL").ok();
    let env: Vec<_> = history.iter().map(|url| ("OSTRO_HISTORY_URL", url.as_str())).collect();
    let Some(cluster) = Cluster::start("load", &env).await else { return };
    let addresses = cluster.addresses();
    // gate -> `width` empty tasks: they become ready together, as after a common upstream task.
    let names: Vec<String> = (0..width).map(|number| format!("empty_{number}")).collect();
    let mut tasks: Vec<(&str, &[&str])> = vec![("gate", &[])];
    tasks.extend(names.iter().map(|name| (name.as_str(), &["gate"][..])));
    let mut ir: serde_json::Value = serde_json::from_str(&flow("load", &tasks, None)).unwrap();
    ir["max_active_tasks"] = 100_000.into();
    put_flow(&addresses, ir.to_string()).await;
    let agents: Vec<_> = (0..setting("LOAD_AGENTS", 2))
        .map(|n| {
            let capacity = setting("LOAD_CAPACITY", 500);
            TestAgent::start(
                &format!("agent{n}"),
                capacity,
                addresses.clone(),
                |_: &_| Duration::ZERO,
                cluster.db.clone(),
            )
        })
        .collect();
    sleep(Duration::from_secs(1)).await; // the agents connect

    let runs = rate * seconds / (width + 1);
    let pause = Duration::from_secs_f64(f64::from(width + 1) / f64::from(rate));
    let began = Instant::now();
    let mut triggers = tokio::task::JoinSet::new();
    for run in 0..runs {
        sleep_until(began + pause * run).await;
        let addresses = addresses.clone();
        triggers.spawn(async move { trigger(&addresses, "load", &format!("run{run}")).await.run });
    }
    let ids = triggers.join_all().await;
    let deadline = Instant::now() + Duration::from_secs(300);
    let journal = loop {
        let journal = cluster.journal().await;
        if ids.iter().all(|run| ends(&journal).contains_key(run)) {
            break journal;
        }
        assert!(Instant::now() < deadline, "runs are stuck, see {}", cluster.directory.display());
        sleep(Duration::from_millis(500)).await;
    };
    // Whether history was written at all while the tasks ran, and how far behind it was.
    if let Some(url) = history {
        let (db, end, asked) = (PgPool::connect(&url).await.unwrap(), cluster.last_seq().await, Instant::now());
        let behind = end - history_seq(&db).await;
        while history_seq(&db).await < end {
            assert!(Instant::now() < deadline, "history does not get to seq {end}");
            sleep(Duration::from_millis(10)).await;
        }
        let took = asked.elapsed().as_millis();
        println!(
            "history was {behind} of {end} facts behind once the runs were seen to have ended, and none {took} ms later"
        );
    }

    let (mut ready, mut running) = (HashMap::new(), HashMap::new());
    for (_, fact) in &journal {
        match fact {
            Fact::TaskReady { at, run, task } => drop(ready.insert((*run, u32::from(*task)), *at)),
            Fact::TaskRunning { at, run, task } => drop(running.insert((*run, u32::from(*task)), *at)),
            _ => {}
        }
    }
    let executions: Vec<_> = agents.iter().flat_map(TestAgent::executions).collect();
    let total = u64::from(runs * (width + 1));
    assert_eq!(executions.len() as u64, total);
    let first = executions.iter().map(|e| e.start).min().unwrap();
    let last = executions.iter().map(|e| e.start).max().unwrap();
    let per_second = total as f64 / (last - first).as_secs_f64();
    let as_core = running.iter().map(|(task, at)| (at - ready[task]) as f64).collect();
    let to_code = executions.iter().map(|e| (e.wall_ms - ready[&(e.token.run, e.token.task)]) as f64).collect();
    println!("{runs} runs of 1+{width} tasks, {total} tasks; asked for {rate}/s, started {per_second:.0}/s");
    println!("ms from TaskReady to TaskRunning, by the core's clock: {}", percentiles(as_core));
    println!("ms from TaskReady to user code running, by the agent's wall clock: {}", percentiles(to_code));
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}
