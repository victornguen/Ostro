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
    Cluster, RealAgent, Stamp, compile, enable_feature, ends, percentiles, put_flow, runs_the_runner, set_limit, skip,
    test_python, trigger_with,
};

const MODULE: &str = "tests.flows.end_to_end";
const POOL: &str = "e2e";

/// The agent's wait between the soft signal and the kill, where a test does not need another.
const GRACE: Duration = Duration::from_secs(1);

/// Three servers with the module's flows and limits, and one real agent. `None`, after saying why, without the
/// services.
async fn start(name: &str, capacity: u32, grace: Duration) -> Option<(Cluster, RealAgent)> {
    if std::env::var_os("TEST_DATABASE_URL").is_none() {
        skip("TEST_DATABASE_URL is not set");
        return None;
    }
    let python = test_python()?;
    let cluster = Cluster::start(name, &[]).await?;
    let addresses = cluster.addresses();
    let (flows, limits) = compile(&python, MODULE, POOL, &cluster.directory.join("ir"));
    for (limit, capacity) in limits {
        set_limit(&addresses, &limit, capacity).await;
    }
    for ir in flows.into_values() {
        put_flow(&addresses, ir).await;
    }
    let agent = RealAgent::start(&cluster, &python, MODULE, POOL, capacity, grace);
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

fn failures(journal: &[(i64, Fact)], flow: &Flow, run: i64, id: &str) -> Vec<(Cause, Option<i64>, Option<String>)> {
    let position = flow.position(id).unwrap();
    let failed = journal.iter().filter_map(|(_, fact)| match fact {
        Fact::TaskFailed { run: r, task, cause, retry_at, reason, .. } if *r == run && *task == position => {
            Some((*cause, *retry_at, reason.clone()))
        }
        _ => None,
    });
    failed.collect()
}

fn stamps_of(agent: &RealAgent, what: &str) -> Vec<Stamp> {
    agent.stamps().into_iter().filter(|stamp| stamp.what == what).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn sdk_flow_passes_values_retries_and_outlives_its_leader() {
    let Some((mut cluster, mut agent)) = start("py_chain", 4, GRACE).await else { return };
    let addresses = cluster.addresses();
    // The other tests here run with the feature off, so that both forms of a failure run end to end.
    enable_feature(&addresses, "failure-cause").await;
    let run = trigger_with(&addresses, "chain", "one", r#"{"n": 3}"#).await.run;

    // The leader dies while `slow` runs: its result must reach the next leader, and it must not run again.
    let slow = agent.stamp("slow", Duration::from_secs(120)).await;
    let (node, epoch) = cluster.lease().await.unwrap();
    assert!(runs_the_runner(slow.pid), "`slow` ended before its leader was killed");
    cluster.servers[node].kill();
    let (next, _) = cluster.leader(epoch).await;
    assert_ne!(next, node);
    assert!(runs_the_runner(slow.pid), "`slow` ended before the next leader took over: it ran across no outage");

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

    // The failing first attempt counts against the author's retries and is retried, under the same key. The journal
    // says why, in the runner's words.
    let failed = failures(&journal, &flow, run, "flaky");
    assert!(matches!(failed[..], [(Cause::User, Some(_), _)]), "{failed:?}");
    assert_eq!(failed[0].2.as_deref(), Some("RuntimeError: the first attempt fails on purpose"));
    let flaky = stamps_of(&agent, "flaky");
    assert_eq!(flaky.iter().map(|stamp| stamp.attempt).collect::<Vec<_>>(), [1, 2]);
    let key = format!("chain/one/{generation}/flaky");
    assert!(flaky.iter().all(|stamp| stamp.idempotency_key == key), "{flaky:?}");
    for what in ["double", "slow", "total"] {
        assert_eq!(stamps_of(&agent, what).len(), 1, "{what} ran more than once:\n{}", agent.output());
    }

    let left = agent.stop();
    assert!(left.is_empty(), "left running: {left:?}, see {directory}");
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

/// When each process was last seen running the runner and first seen not to, by this machine's wall clock in ns. Its
/// end lies between the two: a check that the end came late enough uses the second, one that it came early enough
/// uses the first, so the poll's own delay never fails a correct system. A process is known to run at its stamp.
async fn gone(stamps: &[&Stamp], within: Duration) -> Vec<(i128, i128)> {
    let wall = || std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos() as i128;
    let deadline = Instant::now() + within;
    let mut seen: Vec<(i128, Option<i128>)> = stamps.iter().map(|stamp| (stamp.wall_ns, None)).collect();
    while seen.iter().any(|(_, gone)| gone.is_none()) {
        for (stamp, (last, gone)) in stamps.iter().zip(&mut seen) {
            if gone.is_none() {
                // Read before the look: the process ran at least until then if it is still there.
                let now = wall();
                if runs_the_runner(stamp.pid) { *last = now } else { *gone = Some(wall()) }
            }
        }
        assert!(Instant::now() < deadline, "still running: {seen:?}");
        sleep(Duration::from_millis(10)).await;
    }
    seen.into_iter().map(|(last, gone)| (last, gone.unwrap())).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn sdk_tasks_past_their_timeout_end_on_the_soft_signal_or_the_kill() {
    // Longer than the 1 s elsewhere, so that ending on the soft signal and ending on the kill lie well apart.
    let grace = Duration::from_secs(3);
    let Some((cluster, mut agent)) = start("py_tmo", 4, grace).await else { return };
    let addresses = cluster.addresses();
    let (offset, _) = clock_offset(&cluster).await;
    let run = trigger_with(&addresses, "hangs", "one", "").await.run;
    // Both sleep 600 s with a timeout of 2 s; `stubborn` ignores SIGTERM.
    let stuck = agent.stamp("stuck", Duration::from_secs(120)).await;
    let stubborn = agent.stamp("stubborn", Duration::from_secs(120)).await;
    let seen = gone(&[&stuck, &stubborn], Duration::from_secs(30)).await;

    let (end, journal) = finished(&cluster, &mut agent, run, Duration::from_secs(30)).await;
    let directory = cluster.directory.display();
    assert_eq!(end, RunEnd::Failed, "see {directory}");
    let flow = registered(&journal, "hangs");
    // Times on the database's clock, which the leader's facts use, in ms. `clocks`: what the offset between the two
    // clocks may be wrong by; it was read within a few ms in every run.
    let database = |wall_ns: i128| wall_ns as f64 / 1e6 + offset;
    let clocks = 100.0;
    let (timeout, kill) = (2_000.0, 2_000.0 + grace.as_millis() as f64);
    // Bounds after `TaskRunning`, which is decided before `Start` is sent and so before the agent's timer starts:
    // the lag from it to the timer only makes a task live longer, so it needs room only above. Below: the timeout
    // (soft signal) or the timeout plus the grace (kill). Above: `stuck` must have ended a second before the kill
    // would have come, which leaves 2 s for the lag; `stubborn` within 5 s of its kill, which a missing kill breaks.
    // The two stay apart while the lag stays under 2 s: `stuck` ignoring the soft signal lives past 4 s, `stubborn`
    // ending on it lives under 4.9 s only with a lag under 2.9 s.
    for (stamp, (last_seen, first_gone), lower, upper) in
        [(&stuck, seen[0], timeout, kill - 1_000.0), (&stubborn, seen[1], kill, kill + 5_000.0)]
    {
        let task = stamp.what.as_str();
        let position = flow.position(task).unwrap();
        let at = |wanted: fn(&Fact) -> Option<(i64, u16, i64)>| {
            journal.iter().find_map(|(_, fact)| wanted(fact).filter(|(r, t, _)| *r == run && *t == position)).unwrap().2
        };
        let running = at(|fact| match fact {
            Fact::TaskRunning { at, run, task } => Some((*run, *task, *at)),
            _ => None,
        }) as f64;
        let failed = at(|fact| match fact {
            Fact::TaskFailed { at, run, task, .. } => Some((*run, *task, *at)),
            _ => None,
        }) as f64;
        let (earliest, latest) = (database(last_seen) - running, database(first_gone) - running);
        eprintln!(
            "`{task}` ended {earliest:.0}..{latest:.0} ms after TaskRunning, failed after {:.0}",
            failed - running
        );
        assert!(latest >= lower - clocks, "`{task}` ended {latest:.0} ms after it started, before {lower} ms");
        assert!(earliest < upper, "`{task}` still ran {earliest:.0} ms after it started, past {upper} ms");
        // Its process is gone before its failure is decided.
        assert!(database(last_seen) <= failed + clocks, "`{task}` still ran when it was failed");
        // One attempt each, so the run fails.
        // With the feature off, recorded as before it: no reason.
        assert_eq!(failures(&journal, &flow, run, task), [(Cause::User, None, None)], "{task}");
        assert_eq!(stamps_of(&agent, task).len(), 1, "{task}");
    }
    assert!(agent.log().contains("it ran out of time"), "{}", agent.log());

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
    let Some((cluster, mut agent)) = start("py_warm", width, GRACE).await else { return };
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
    let since_running = percentiles(from_running);
    // Not the child's warm start alone: between the two lie the commit, `Start`, and the agent's disk record of the
    // attempt with any queue in front of it.
    println!("ms from the journal's TaskRunning to the function's first line: {since_running}");
    println!("ms from TaskReady to the function's first line (with fork and queueing): {}", percentiles(from_ready));
    let left = agent.stop();
    assert!(left.is_empty(), "left running: {left:?}");
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}
