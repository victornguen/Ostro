//! End to end: flows written with the Python SDK and compiled by it (`python/tests/flows/end_to_end.py`), run by three
//! servers and the real agent, whose runner host runs their tasks. Needs `TEST_DATABASE_URL` and `OSTRO_TEST_PYTHON`.
//! `WARM_RUNS` (runs of 50 tasks) turns on a smoke measurement of warm starts, which otherwise does nothing.
#![allow(clippy::unwrap_used, clippy::panic, clippy::print_stdout)]

mod cluster;

use std::collections::HashMap;
use std::time::Duration;

use ostro_core::fact::{Cause, Fact, RunEnd, Value};
use ostro_core::ir::Flow;
use serde_json::{Value as Json, json};
use tokio::time::{Instant, sleep};

use crate::cluster::{
    Cluster, RealAgent, Stamp, compile, ends, percentiles, put_flow, runs_the_runner, test_python, trigger_with,
};

const MODULE: &str = "tests.flows.end_to_end";
const POOL: &str = "e2e";

/// Three servers with the module's flows, and one real agent. `None`, after saying why, without the services.
async fn start(name: &str, capacity: u32) -> Option<(Cluster, RealAgent)> {
    if std::env::var_os("TEST_DATABASE_URL").is_none() {
        eprintln!("SKIPPED: TEST_DATABASE_URL is not set");
        return None;
    }
    let python = test_python()?;
    let cluster = Cluster::start(name, &[]).await?;
    let addresses = cluster.addresses();
    for ir in compile(&python, MODULE, POOL, &cluster.directory.join("ir")).into_values() {
        put_flow(&addresses, ir).await;
    }
    let agent = RealAgent::start(&cluster, &python, MODULE, POOL, capacity);
    Some((cluster, agent))
}

/// How the run ended, and the journal then.
async fn finished(cluster: &Cluster, agent: &mut RealAgent, run: i64, within: Duration) -> (RunEnd, Vec<(i64, Fact)>) {
    let deadline = Instant::now() + within;
    loop {
        let journal = cluster.journal().await;
        if let Some(end) = ends(&journal).get(&run) {
            return (*end, journal);
        }
        agent.check_alive();
        let directory = cluster.directory.display();
        assert!(Instant::now() < deadline, "run {run} did not end, see {directory}:\n{}", agent.output());
        sleep(Duration::from_millis(200)).await;
    }
}

fn registered(journal: &[(i64, Fact)], id: &str) -> Flow {
    let mut flows = journal.iter().filter_map(|(_, fact)| match fact {
        Fact::FlowRegistered { flow, .. } if flow.id() == id => Some(flow.clone()),
        _ => None,
    });
    flows.next_back().unwrap()
}

/// The `RunCreated` fact's parameters and generation.
fn created(journal: &[(i64, Fact)], run: i64) -> (Json, u32) {
    let created = journal.iter().find_map(|(_, fact)| match fact {
        Fact::RunCreated { run: id, params, generation, .. } if *id == run => Some((params.clone(), *generation)),
        _ => None,
    });
    created.unwrap()
}

/// The accepted result of each task of the run: (attempt, value of `return`), by task id.
fn results(journal: &[(i64, Fact)], flow: &Flow, run: i64) -> HashMap<String, (u32, Json)> {
    let mut results = HashMap::new();
    for (_, fact) in journal {
        if let Fact::TaskSucceeded { token, outputs, .. } = fact
            && token.run == run
        {
            let id = flow.task(token.task).unwrap().id.clone();
            let value = match outputs.iter().find(|data| data.name == "return").map(|data| &data.value) {
                Some(Value::Inline(value)) => value.clone(),
                other => panic!("task {id} returned {other:?}"),
            };
            assert!(results.insert(id.clone(), (token.attempt, value)).is_none(), "{id} succeeded twice");
        }
    }
    results
}

fn failures(journal: &[(i64, Fact)], flow: &Flow, run: i64, id: &str) -> Vec<(Cause, Option<i64>)> {
    let position = flow.position(id).unwrap();
    let failed = journal.iter().filter_map(|(_, fact)| match fact {
        Fact::TaskFailed { run: r, task, cause, retry_at, .. } if *r == run && *task == position => {
            Some((*cause, *retry_at))
        }
        _ => None,
    });
    failed.collect()
}

fn stamps_of(agent: &RealAgent, what: &str) -> Vec<Stamp> {
    agent.stamps().into_iter().filter(|stamp| stamp.what == what).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_flow_from_the_sdk_passes_values_retries_and_outlives_its_leader() {
    let Some((mut cluster, mut agent)) = start("py_chain", 4).await else { return };
    let addresses = cluster.addresses();
    let run = trigger_with(&addresses, "chain", "one", r#"{"n": 3}"#).await.run;

    // The leader dies while `slow` runs: its result must reach the next leader, and it must not run again.
    let slow = agent.stamp("slow", Duration::from_secs(120)).await;
    let (node, epoch) = cluster.lease().await.unwrap();
    assert!(runs_the_runner(slow.pid), "`slow` ended before its leader was killed");
    cluster.servers[node].kill();
    let (next, _) = cluster.leader(epoch).await;
    assert_ne!(next, node);

    let (end, journal) = finished(&cluster, &mut agent, run, Duration::from_secs(120)).await;
    let directory = cluster.directory.display();
    assert_eq!(end, RunEnd::Succeeded, "see {directory}:\n{}", agent.output());
    let (params, generation) = created(&journal, run);
    assert_eq!(params, json!({"n": 3}));

    // n = 3 -> double 6 -> flaky 7 -> slow 7; total = 6 + 7.
    let flow = registered(&journal, "chain");
    let results = results(&journal, &flow, run);
    let values: HashMap<&str, (u32, Json)> = results.iter().map(|(id, result)| (id.as_str(), result.clone())).collect();
    let expected = HashMap::from([
        ("double", (1, json!(6))),
        ("flaky", (2, json!(7))),
        ("slow", (1, json!(7))),
        ("total", (1, json!(13))),
    ]);
    assert_eq!(values, expected);

    // The failing first attempt counts against the author's retries and is retried, under the same key.
    let failed = failures(&journal, &flow, run, "flaky");
    assert!(matches!(failed[..], [(Cause::User, Some(_))]), "{failed:?}");
    let flaky = stamps_of(&agent, "flaky");
    assert_eq!(flaky.iter().map(|stamp| stamp.attempt).collect::<Vec<_>>(), [1, 2]);
    let key = format!("chain/one/{generation}/flaky");
    assert!(flaky.iter().all(|stamp| stamp.idempotency_key == key), "{flaky:?}");
    assert!(
        agent.output().contains("RuntimeError: the first attempt fails on purpose")
            || agent.log().contains("RuntimeError: the first attempt fails on purpose"),
        "the reason is lost"
    );
    for what in ["double", "slow", "total"] {
        assert_eq!(stamps_of(&agent, what).len(), 1, "{what} ran more than once:\n{}", agent.output());
    }

    let left = agent.stop();
    assert!(left.is_empty(), "left running: {left:?}, see {directory}");
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_task_past_its_timeout_is_killed_and_fails_its_run() {
    let Some((cluster, mut agent)) = start("py_tmo", 4).await else { return };
    let addresses = cluster.addresses();
    let run = trigger_with(&addresses, "hangs", "one", "").await.run;
    let stuck = agent.stamp("stuck", Duration::from_secs(120)).await;

    // `stuck` sleeps 600 s and has 2: one attempt, so the run fails.
    let (end, journal) = finished(&cluster, &mut agent, run, Duration::from_secs(30)).await;
    let directory = cluster.directory.display();
    assert_eq!(end, RunEnd::Failed, "see {directory}");
    let flow = registered(&journal, "hangs");
    assert_eq!(failures(&journal, &flow, run, "stuck"), [(Cause::User, None)]);
    // Its process is ended before the failure is reported.
    assert!(!runs_the_runner(stuck.pid), "the task outlived its failure");
    let running = journal.iter().find_map(|(_, fact)| match fact {
        Fact::TaskRunning { at, run: r, .. } if *r == run => Some(*at),
        _ => None,
    });
    let failed = journal.iter().find_map(|(_, fact)| match fact {
        Fact::TaskFailed { at, run: r, .. } if *r == run => Some(*at),
        _ => None,
    });
    let ran = failed.unwrap() - running.unwrap();
    // The kill takes at most the 1 s grace: anything later was not its timeout, which is 2 s.
    assert!((2_000..6_000).contains(&ran), "failed {ran} ms after it started, with a timeout of 2,000 ms");
    assert!(agent.log().contains("it ran out of time"), "{}", agent.log());
    assert_eq!(stamps_of(&agent, "stuck").len(), 1);

    let left = agent.stop();
    assert!(left.is_empty(), "left running: {left:?}, see {directory}");
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

/// The database's clock minus this machine's, in ms: the core's times come from the database's clock.
async fn clock_offset(cluster: &Cluster) -> (f64, f64) {
    let wall = || std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs_f64() * 1e3;
    let before = wall();
    let database: f64 = cluster.count("select (extract(epoch from clock_timestamp()) * 1000)::bigint").await as f64;
    let after = wall();
    (database - (before + after) / 2.0, after - before)
}

#[tokio::test(flavor = "multi_thread")]
async fn warm_starts() {
    let runs: u32 = std::env::var("WARM_RUNS").map_or(0, |text| text.parse().unwrap());
    if runs == 0 {
        eprintln!("SKIPPED: WARM_RUNS is not set");
        return;
    }
    let width = 50;
    let Some((cluster, mut agent)) = start("py_warm", width).await else { return };
    let addresses = cluster.addresses();
    let (offset, uncertainty) = clock_offset(&cluster).await;
    let mut triggers = tokio::task::JoinSet::new();
    for number in 0..runs {
        let addresses = addresses.clone();
        triggers.spawn(async move { trigger_with(&addresses, "fan", &format!("w{number}"), r#"{"n": 1}"#).await.run });
    }
    let ids = triggers.join_all().await;
    let mut journal = vec![];
    for &run in &ids {
        let (end, at_end) = finished(&cluster, &mut agent, run, Duration::from_secs(300)).await;
        assert_eq!(end, RunEnd::Succeeded);
        journal = at_end;
    }

    let flow = registered(&journal, "fan");
    let (mut ready, mut running, mut keys) = (HashMap::new(), HashMap::new(), HashMap::new());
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
    let stamps = stamps_of(&agent, "warm");
    let total = runs * width;
    assert_eq!(stamps.len(), total as usize);
    let (mut from_running, mut from_ready) = (vec![], vec![]);
    for stamp in &stamps {
        let (prefix, task) = stamp.idempotency_key.rsplit_once('/').unwrap();
        let at = (keys[prefix], flow.position(task).unwrap());
        // The task's first line on the database's clock.
        let line = stamp.wall_ns as f64 / 1e6 + offset;
        from_running.push(line - running[&at] as f64);
        from_ready.push(line - ready[&at] as f64);
    }
    let first_ready = ready.values().min().copied().unwrap() as f64;
    let last_line = stamps.iter().map(|stamp| stamp.wall_ns).max().unwrap() as f64 / 1e6 + offset;
    let per_second = f64::from(total) / ((last_line - first_ready) / 1e3);
    let profile = if cfg!(debug_assertions) { "debug" } else { "release" };
    println!("{profile} build; {runs} runs of {width} tasks, agent capacity {width}: {total} tasks");
    println!("clock offset database - machine {offset:.1} ms, read within {uncertainty:.1} ms");
    println!("first TaskReady to last first line: {per_second:.1} tasks started per second");
    println!(
        "ms from TaskRunning (Start follows its commit) to the function's first line: {}",
        percentiles(from_running)
    );
    println!("ms from TaskReady to the function's first line (with fork and queueing): {}", percentiles(from_ready));
    let left = agent.stop();
    assert!(left.is_empty(), "left running: {left:?}");
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}
