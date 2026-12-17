//! Measurements, not checks: how long from "dependencies met" to "task code running" at a given rate of empty tasks.
//! Does nothing unless LOAD_RATE is set (tasks per second). LOAD_SECONDS (30), LOAD_AGENTS (2), LOAD_CAPACITY (500)
//! and LOAD_WIDTH (50, tasks per run) shape it. With OSTRO_TEST_PYTHON the tasks are real ones that note the time
//! themselves, otherwise the agents only pretend to run them. LOAD_MODE=process asks for a fresh interpreter each.
#![allow(clippy::unwrap_used, clippy::panic, clippy::print_stdout)]

mod cluster;

use std::path::Path;
use std::time::{Duration, Instant};

use ostro_proto::{PutDagRequest, SetPoolRequest, TriggerRequest};
use serde_json::json;
use tokio::time::sleep;

use crate::cluster::{Cluster, ask};

fn setting(name: &str, default: u32) -> u32 {
    std::env::var(name).map_or(default, |text| text.parse().unwrap())
}

fn percentiles(mut values: Vec<f64>) -> String {
    values.sort_by(f64::total_cmp);
    let at = |share: f64| values[((values.len() - 1) as f64 * share) as usize];
    format!("p50 {:.1}, p95 {:.1}, p99 {:.1}, max {:.1}", at(0.5), at(0.95), at(0.99), at(1.0))
}

#[tokio::test(flavor = "multi_thread")]
async fn load() {
    let rate = setting("LOAD_RATE", 0);
    if rate == 0 {
        eprintln!("SKIPPED: LOAD_RATE is not set");
        return;
    }
    let (seconds, width) = (setting("LOAD_SECONDS", 30), setting("LOAD_WIDTH", 50));
    let python = std::env::var("OSTRO_TEST_PYTHON").ok();
    let mode = std::env::var("LOAD_MODE").unwrap_or_else(|_| "warm".into());
    let capacity = setting("LOAD_CAPACITY", 500).to_string();
    let dags = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python/tests/sdk/dags");
    let mut env = vec![("OSTRO_CAPACITY", capacity.as_str()), ("STARTS", "starts")];
    match &python {
        Some(python) => env.extend([("OSTRO_PYTHON", python.as_str()), ("OSTRO_DAGS", dags.to_str().unwrap())]),
        None => env.push(("OSTRO_STUB_MS", "0")),
    }
    let cluster = Cluster::start("load", setting("LOAD_AGENTS", 2) as usize, &env).await.unwrap();
    let addresses = cluster.addresses();

    // gate -> `width` empty tasks: they become ready together, as after a common upstream task.
    let task = |id: String, after: &[&str]| {
        json!({"id": id, "after": after, "pool": "load", "pool_slots": 1, "priority": 1, "retries": 0, "mode": mode,
               "retry_delay_ms": 0, "retry_backoff": 1.0, "max_retry_delay_ms": null})
    };
    let mut tasks = vec![task("gate".into(), &[])];
    tasks.extend((0..width).map(|number| task(format!("empty_{number}"), &["gate"])));
    let graph = json!({"format": 1, "dag_id": "load", "file": "load.py", "worker_group": "default", "schedule": null,
                       "catchup": false, "start_ms": null, "end_ms": null, "max_active_runs": 10_000,
                       "max_active_tasks": 10_000, "tasks": tasks});
    let pool = SetPoolRequest { name: "load".into(), slots: 100_000 };
    ask(&addresses, |mut client| {
        let pool = pool.clone();
        async move { client.set_pool(pool).await }
    })
    .await;
    let dag = PutDagRequest { graph_json: graph.to_string(), version: "v1".into() };
    ask(&addresses, |mut client| {
        let dag = dag.clone();
        async move { client.put_dag(dag).await }
    })
    .await;
    while cluster.count("select count(*) from pool").await < 2 {
        sleep(Duration::from_millis(50)).await;
    }
    sleep(Duration::from_secs(if python.is_some() { 15 } else { 3 })).await; // the agents connect

    let runs = rate * seconds / (width + 1);
    let pause = Duration::from_secs_f64(f64::from(width + 1) / f64::from(rate));
    let began = Instant::now();
    let mut triggers = tokio::task::JoinSet::new();
    for run in 0..runs {
        tokio::time::sleep_until((began + pause * run).into()).await;
        let request = TriggerRequest {
            dag_id: "load".into(),
            run_key: format!("run{run}"),
            logical_at: None,
            conf_json: String::new(),
        };
        let addresses = addresses.clone();
        triggers.spawn(async move {
            ask(&addresses, |mut client| {
                let request = request.clone();
                async move { client.trigger(request).await }
            })
            .await
        });
    }
    triggers.join_all().await;
    let deadline = Instant::now() + Duration::from_secs(300);
    while cluster.count("select count(*) from run where state in ('queued', 'running')").await > 0 {
        assert!(Instant::now() < deadline, "runs are stuck, see {}", cluster.directory.display());
        sleep(Duration::from_millis(100)).await;
    }

    let total = i64::from(runs * (width + 1));
    assert_eq!(cluster.count("select count(*) from task where state = 'success'").await, total);
    let sql = "select (extract(epoch from started_at - ready_at) * 1000)::float8 from task";
    let started: Vec<f64> = sqlx::query_scalar(sql).fetch_all(&cluster.db).await.unwrap();
    let sql = "select (count(*) / extract(epoch from max(finished_at) - min(ready_at)))::float8 from task";
    let reached: f64 = sqlx::query_scalar(sql).fetch_one(&cluster.db).await.unwrap();
    println!("{runs} runs of 1+{width} tasks, {total} tasks; asked for {rate}/s, finished {reached:.0}/s");
    println!("ms from ready to started, as the core knows it: {}", percentiles(started));
    if python.is_some() {
        let sql = "select run, task, (extract(epoch from ready_at) * 1000)::float8 from task";
        let ready: Vec<(i64, i32, f64)> = sqlx::query_as(sql).fetch_all(&cluster.db).await.unwrap();
        let sql = "select run_key, id from run";
        let keys: std::collections::HashMap<String, i64> =
            sqlx::query_as::<_, (String, i64)>(sql).fetch_all(&cluster.db).await.unwrap().into_iter().collect();
        let ready: std::collections::HashMap<_, _> =
            ready.into_iter().map(|(run, task, at)| ((run, task), at)).collect();
        let text = std::fs::read_to_string(cluster.directory.join("starts")).unwrap();
        let waits = text.lines().map(|line| {
            let fields: Vec<&str> = line.split(' ').collect();
            let task = fields[1].strip_prefix("empty_").map_or(0, |number| number.parse::<i32>().unwrap() + 1);
            fields[2].parse::<f64>().unwrap() - ready[&(keys[fields[0]], task)]
        });
        println!("ms from ready to the task's own clock: {}", percentiles(waits.collect()));
    }
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}
