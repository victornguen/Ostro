//! End to end: flows written with the Python SDK and compiled by it (`python/tests/flows/end_to_end.py`), run by three
//! servers and the real agent, whose runner host runs their tasks. Needs `TEST_DATABASE_URL` and `OSTRO_TEST_PYTHON`.
//! `WARM_RUNS` (runs of 50 tasks) turns on a smoke measurement of warm starts, which otherwise does nothing, and
//! `CODE_RUNS` (runs of one task each way) one of what published code costs. Values by reference and published code
//! also need the local store: `OSTRO_TEST_S3`, `OSTRO_TEST_S3_KEY` and `OSTRO_TEST_S3_SECRET`.
#![allow(clippy::unwrap_used, clippy::panic, clippy::print_stdout, clippy::disallowed_types)]

mod cluster;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use ostro_blob::testing::{self, store};
use ostro_core::fact::{Cause, Fact, Ref, RunEnd, Value};
use ostro_core::ir::Flow;
use ostro_proto::console::get_task_log_request::Where;
use ostro_proto::console::{
    FeatureMissing, GetFlowRequest, GetOverviewRequest, GetPastRunRequest, GetRecentRunsRequest, GetRunRequest,
    GetSourceRequest, GetTaskDataRequest, GetTaskLogRequest, ListEndedRunsRequest, Rank, Remark, TaskLog, remark::Why,
};
use ostro_proto::v2::{self as control, CancelRequest};
use serde_json::{Value as Json, json};
use tokio::time::{Instant, sleep};

use crate::cluster::{
    Browser, Cluster, HistoryDatabase, RealAgent, Stamp, app, ask, browser, bucket, clock_offset, compile,
    enable_feature, ends, percentiles, put_flow, put_flow_command, python_project, random, runs_the_runner, set_limit,
    skip, test_python, trigger, trigger_with,
};

const MODULE: &str = "tests.flows.end_to_end";
const POOL: &str = "e2e";

/// The agent's wait between the soft signal and the kill, where a test does not need another.
const GRACE: Duration = Duration::from_secs(1);

/// Three servers with the module's flows and limits, and one real agent with more settings `env`. `None`, after saying
/// why, without the services.
async fn start(name: &str, capacity: u32, grace: Duration, env: &[(&str, String)]) -> Option<(Cluster, RealAgent)> {
    start_with(&[], name, capacity, grace, env).await
}

/// As `start`, with more settings `servers` for the servers.
async fn start_with(
    servers: &[(&str, &str)],
    name: &str,
    capacity: u32,
    grace: Duration,
    env: &[(&str, String)],
) -> Option<(Cluster, RealAgent)> {
    if std::env::var_os("TEST_DATABASE_URL").is_none() {
        skip("TEST_DATABASE_URL is not set");
        return None;
    }
    let python = test_python()?;
    let cluster = Cluster::start(name, servers).await?;
    let addresses = cluster.addresses();
    let (flows, limits) = compile(&python, MODULE, POOL, &cluster.directory.join("ir"));
    for (limit, capacity) in limits {
        set_limit(&addresses, &limit, capacity).await;
    }
    for ir in flows.into_values() {
        put_flow(&addresses, ir).await;
    }
    let agent = RealAgent::start(&cluster, &python, MODULE, POOL, capacity, grace, env);
    Some((cluster, agent))
}

/// What `compile` writes with the real SDK and `put-flow` publishes: the console gives the text of each function.
#[tokio::test(flavor = "multi_thread")]
async fn sdk_source_is_published_and_served() {
    let Some(store) = store() else { return };
    let Some(python) = test_python() else { return };
    let (_, storage) = bucket(&store, "e2e-source");
    let app = app("py_src");
    let mut env = vec![("OSTRO_CONSOLE_DIR", app.to_str().unwrap())];
    env.extend(storage.iter().map(|(name, value)| (*name, value.as_str())));
    let Some(cluster) = Cluster::start("py_src", &env).await else { return };
    set_limit(&cluster.addresses(), "waits for a leader", 1).await;
    let out = cluster.directory.join("ir");
    let (flows, _) = compile(&python, MODULE, POOL, &out);
    let output = put_flow_command(&cluster, &out.join("chain.json"), &storage);
    let said = String::from_utf8(output.stderr).unwrap();
    assert!(output.status.success() && said.is_empty(), "{said}");

    let chain: Json = serde_json::from_str(&flows["chain"]).unwrap();
    let mut browser = browser(&cluster.consoles()[0], false);
    let mut texts = HashMap::new();
    for task in chain["tasks"].as_array().unwrap() {
        let request = GetSourceRequest { code_hash: task["code_hash"].as_str().unwrap().into() };
        let text = browser.get_source(request).await.unwrap().into_inner().text;
        let name = task["entrypoint"].as_str().unwrap().strip_prefix(&format!("{MODULE}:")).unwrap();
        assert!(text.contains(&format!("\ndef {name}(")), "{text}");
        texts.insert(name.to_owned(), text);
    }
    assert_eq!(texts.len(), 4, "{texts:?}");
    let double = "@task(timeout=LONGEST)\ndef double(n: int, factor: int) -> int:\n    _stamp(\"double\")\n    \
                  return n * factor\n";
    assert_eq!(texts["double"], double);
    std::fs::remove_dir_all(&cluster.directory).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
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
    let Some((mut cluster, mut agent)) = start("py_chain", 4, GRACE, &[]).await else { return };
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
    assert_eq!(params, json!({"n": 3, "factor": 2}), "`factor` was not given: the run has the flow's default");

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
    let Some((cluster, mut agent)) = start("py_tmo", 4, grace, &[]).await else { return };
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

#[tokio::test(flavor = "multi_thread")]
async fn warm_starts() {
    let runs: u32 = std::env::var("WARM_RUNS").map_or(0, |text| text.parse().unwrap());
    if runs == 0 {
        eprintln!("SKIPPED: WARM_RUNS is not set");
        return;
    }
    let width = 50;
    let Some((cluster, mut agent)) = start("py_warm", width, GRACE, &[]).await else { return };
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

// Values by reference.

/// [`testing::signed`], with what it printed as text.
fn signed(store: &(String, String, String), args: &[&str]) -> (u16, String) {
    let (status, printed) = testing::signed(store, args);
    (status, String::from_utf8(printed).unwrap())
}

/// A versioned bucket of the test's own, and the agent's settings for it.
/// What the store says of the newest version at `url`: version id, ETag without quotes, size.
fn head(store: &(String, String, String), url: &str) -> (String, String, u64) {
    let (status, headers) = signed(store, &["-I", url]);
    assert_eq!(status, 200, "{headers}");
    let header = |name: &str| {
        let found = headers.lines().find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case(name).then(|| value.trim().to_owned())
        });
        found.unwrap_or_else(|| panic!("no {name} in {headers}"))
    };
    (header("x-amz-version-id"), header("etag").trim_matches('"').to_owned(), header("content-length").parse().unwrap())
}

/// The count and SHA-256 of the rows in `file`, a table as the runner stores it: one row per line.
fn summary(python: &str, file: &Path) -> Json {
    let script = "import hashlib, sys; data = open(sys.argv[1], 'rb').read(); \
                  print(data.count(b'\\n'), hashlib.sha256(data).hexdigest())";
    let output = Command::new(python).args(["-c", script]).arg(file).output().unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let text = String::from_utf8(output.stdout).unwrap();
    let (count, digest) = text.trim().split_once(' ').unwrap();
    json!({"count": count.parse::<u64>().unwrap(), "digest": digest})
}

/// The outputs of the accepted result of task `id` of the run, if there is one yet.
fn succeeded(journal: &[(i64, Fact)], flow: &Flow, run: i64, id: &str) -> Option<Vec<Value>> {
    let position = flow.position(id).unwrap();
    journal.iter().find_map(|(_, fact)| match fact {
        Fact::TaskSucceeded { token, outputs, .. } if token.run == run && token.task == position => {
            Some(outputs.iter().map(|data| data.value.clone()).collect())
        }
        _ => None,
    })
}

/// A table written by one task and read by the next passes through storage. The journal holds the reference the
/// agent built from the store's own answer, and none of the rows; the reader reads the version that was accepted,
/// although the test overwrote the object at the same key while a limit held the reader back. A reader whose code
/// needs a column the writer did not write fails without retry before its code runs. No log and no fact holds a
/// signed URL or the storage secret.
#[tokio::test(flavor = "multi_thread")]
async fn inv13_a_table_passes_by_reference_and_the_reader_gets_the_accepted_version() {
    let Some(store) = store() else { return };
    let Some(python) = test_python() else { return };
    let (bucket, env) = bucket(&store, "e2e");
    let Some((cluster, mut agent)) = start("py_ref", 4, GRACE, &env).await else { return };
    let addresses = cluster.addresses();
    enable_feature(&addresses, "failure-cause").await;
    set_limit(&addresses, "e2e-ref-gate", 0).await;
    let run = trigger_with(&addresses, "by_ref", "one", r#"{"n": 5}"#).await.run;

    // The writer's result is accepted while the reader waits for the limit.
    let deadline = Instant::now() + Duration::from_secs(60);
    let (journal, outputs) = loop {
        let journal = cluster.journal().await;
        let flow = registered(&journal, "by_ref");
        if let Some(outputs) = succeeded(&journal, &flow, run, "write_sales") {
            break (journal, outputs);
        }
        agent.check_alive();
        assert!(Instant::now() < deadline, "the writer did not succeed:\n{}\n{}", agent.log(), agent.output());
        sleep(Duration::from_millis(200)).await;
    };
    let [Value::Ref(stored)] = &outputs[..] else { panic!("not one output by reference: {outputs:?}") };
    let Ref { uri, version_id, checksum, size, schema } = stored.clone();
    let key = uri.strip_prefix(&format!("s3://{bucket}/")).unwrap().to_owned();
    let object = format!("{}/{bucket}/{key}", store.0);
    let (newest, etag, length) = head(&store, &object);
    assert_eq!(
        (version_id.as_str(), checksum.as_str(), size),
        (newest.as_str(), format!("etag:{etag}").as_str(), length)
    );
    let columns = json!({"id": {"kind": "int"}, "label": {"kind": "str"}, "amount": {"kind": "int"}});
    assert_eq!(schema, json!({"codec": "jsonl", "type": {"kind": "table", "columns": columns}}));
    let first = cluster.directory.join("first.jsonl");
    let versioned = format!("{object}?versionId={version_id}");
    assert_eq!(signed(&store, &["-o", first.to_str().unwrap(), &versioned]).0, 200);
    let written = summary(&python, &first);
    assert_eq!(written["count"], 5);
    assert!(!format!("{journal:?}").contains("e2e-row"), "the journal holds bytes of the rows");

    // Other rows at the same key: a new version, which the accepted reference must not read.
    let other = "{\"id\":100,\"label\":\"overwritten\",\"amount\":1}\n";
    assert_eq!(signed(&store, &["-X", "PUT", "--data-binary", other, &object]).0, 200);
    assert_ne!(head(&store, &object).0, version_id, "the overwrite made no new version");
    // Only now may the reader start: until here the limit held it back.
    let journal = cluster.journal().await;
    let reader = registered(&journal, "by_ref").position("count_sales").unwrap();
    let started = journal.iter().any(|(_, fact)| match fact {
        Fact::TaskAssigned { token, .. } => token.run == run && token.task == reader,
        Fact::TaskRunning { run: r, task, .. } => *r == run && *task == reader,
        _ => false,
    });
    assert!(!started, "the reader started before the overwrite");
    set_limit(&addresses, "e2e-ref-gate", 1).await;

    let (end, journal) = finished(&cluster, &mut agent, run, Duration::from_secs(60)).await;
    let directory = cluster.directory.display();
    assert_eq!(end, RunEnd::Succeeded, "see {directory}:\n{}", agent.output());
    let flow = registered(&journal, "by_ref");
    let read = succeeded(&journal, &flow, run, "count_sales").unwrap();
    assert_eq!(read, [Value::Inline(written)], "the reader did not read what the writer wrote");

    // Deployed code that drifted from what was compiled: the reader's code needs a column the writer lacks.
    let compiled = std::fs::read_to_string(cluster.directory.join("ir/by_ref_drifted.json")).unwrap();
    let mut ir: Json = serde_json::from_str(&compiled).unwrap();
    let version = format!("{}-drifted", ir["version"].as_str().unwrap());
    ir["version"] = json!(version);
    let reader = ir["tasks"].as_array_mut().unwrap().iter_mut().find(|task| task["id"] == "count_sales").unwrap();
    reader["entrypoint"] = json!(format!("{MODULE}:count_regions"));
    put_flow(&addresses, ir.to_string()).await;
    let drifted = trigger_with(&addresses, "by_ref_drifted", "one", r#"{"n": 2}"#).await.run;
    let (end, journal) = finished(&cluster, &mut agent, drifted, Duration::from_secs(60)).await;
    assert_eq!(end, RunEnd::Failed, "see {directory}");
    let flow = registered(&journal, "by_ref_drifted");
    assert_eq!(flow.version(), version);
    let failed = failures(&journal, &flow, drifted, "count_sales");
    assert!(matches!(failed[..], [(Cause::User, None, Some(_))]), "{failed:?}");
    let reason = failed[0].2.clone().unwrap();
    assert!(reason.contains("input `rows`") && reason.contains("column `region` is missing"), "{reason}");
    assert!(stamps_of(&agent, "count_regions").is_empty(), "the reader's code ran:\n{}", agent.output());

    let mut texts = vec![("the journal".to_owned(), format!("{journal:?}"))];
    texts.push(("the agent's log".to_owned(), agent.log()));
    texts.push(("the tasks' output".to_owned(), agent.output()));
    for number in 0..cluster.servers.len() {
        texts.push((format!("server {number}'s log"), cluster.log(number)));
    }
    for (what, text) in texts {
        assert!(!text.contains("X-Amz-Signature"), "{what} holds a signed URL");
        assert!(!text.contains(store.2.as_str()), "{what} holds the storage secret");
    }
    let left = agent.stop();
    assert!(left.is_empty(), "left running: {left:?}, see {directory}");
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

// What a task prints.

/// Ends the process however the test ends.
struct Killed(u32);

impl Drop for Killed {
    fn drop(&mut self) {
        drop(Command::new("kill").args(["-KILL", &self.0.to_string()]).status());
    }
}

/// A process that a task left behind, tied to it by nothing but the output it still holds, keeps the next agent from
/// starting until it is gone: while it lives, the old worker is not confirmed gone.
#[tokio::test(flavor = "multi_thread")]
async fn inv9_the_next_agent_waits_for_a_process_that_holds_a_tasks_output() {
    let Some(store) = store() else { return };
    let Some(python) = test_python() else { return };
    let (bucket, env) = bucket(&store, "e2e-inv9");
    let Some((cluster, mut agent)) = start("py_inv9", 4, GRACE, &env).await else { return };
    let run = trigger_with(&cluster.addresses(), "leaves", "one", "").await.run;
    let (end, journal) = finished(&cluster, &mut agent, run, Duration::from_secs(60)).await;
    assert_eq!(end, RunEnd::Succeeded, "see {}:\n{}", cluster.directory.display(), agent.output());
    let left = results(&journal, &registered(&journal, "leaves"), run)["leave"].1.as_u64().unwrap();
    let left = Killed(u32::try_from(left).unwrap());
    let lives = || Command::new("kill").args(["-0", &left.0.to_string()]).status().unwrap().success();
    assert!(lives(), "the test needs a process that outlives its task");

    // Its log ends with its task all the same: what the process prints later is not the task's.
    let log = format!("logs/test/leaves/{run}/leave/1/");
    let deadline = Instant::now() + Duration::from_secs(10);
    while !testing::versions(&store, &bucket, &log).contains(&format!("{log}end")) {
        assert!(Instant::now() < deadline, "the log has no end:\n{}", agent.log());
        sleep(Duration::from_millis(50)).await;
    }

    let attached = |agent: &RealAgent| agent.log().matches("attached").count();
    let before = attached(&agent);
    agent.crash();
    let mut next = RealAgent::start(&cluster, &python, MODULE, POOL, 4, GRACE, &env);
    sleep(Duration::from_secs(4)).await;
    next.check_alive();
    assert!(lives(), "the process ended by itself");
    assert_eq!(attached(&next), before, "the next agent started beside a process of the one before");
    drop(left);
    let deadline = Instant::now() + Duration::from_secs(30);
    while attached(&next) == before {
        next.check_alive();
        assert!(Instant::now() < deadline, "the next agent did not start once the process was gone:\n{}", next.log());
        sleep(Duration::from_millis(50)).await;
    }
    let left = next.stop();
    assert!(left.is_empty(), "left running: {left:?}, see {}", cluster.directory.display());
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

/// What a real task prints, what it tells `logging` and the traceback it ends with are in the store under a key that
/// the journal alone gives, with a log for each attempt; and the first of it while the task still runs. The console's
/// server gives each of them.
#[tokio::test(flavor = "multi_thread")]
async fn a_tasks_output_is_in_the_store_a_log_for_each_attempt() {
    let Some(store) = store() else { return };
    let (bucket, env) = bucket(&store, "e2e-logs");
    let app = app("py_logs");
    let mut servers = vec![("OSTRO_CONSOLE_DIR", app.to_str().unwrap())];
    servers.extend(env.iter().map(|(name, value)| (*name, value.as_str())));
    // The first attempt prints a line and then waits for this file, so that it still runs however slow the machine is.
    let go = app.join("go");
    let tasks = [env.as_slice(), &[("OSTRO_E2E_GO", go.display().to_string())]].concat();
    let Some((cluster, mut agent)) = start_with(&servers, "py_logs", 4, GRACE, &tasks).await else { return };
    let directory = cluster.directory.display().to_string();
    let mut console = browser(&cluster.consoles()[0], false);
    let mut log = async |run: i64, attempt: u32, wanted: Option<Where>| -> TaskLog {
        let request = GetTaskLogRequest { run, task: "talk".into(), attempt, r#where: wanted };
        console.get_task_log(request).await.unwrap().into_inner()
    };
    let run = trigger_with(&cluster.addresses(), "talks", "one", "").await.run;
    let prefix = |attempt: u32| format!("logs/test/talks/{run}/talk/{attempt}/");
    let names = |attempt: u32| {
        let keys = testing::versions(&store, &bucket, &prefix(attempt));
        keys.iter().map(|key| key.strip_prefix(&prefix(attempt)).unwrap().to_owned()).collect::<Vec<_>>()
    };
    let deadline = Instant::now() + Duration::from_secs(60);
    while names(1).is_empty() {
        agent.check_alive();
        assert!(Instant::now() < deadline, "no log, see {directory}:\n{}", agent.log());
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(names(1), ["000000"], "the task waits after its first line: this one is of a running task");
    let first = testing::object(&store, &bucket, &format!("{}000000", prefix(1)));
    assert_eq!(first, b"before the pause, attempt 1\n");
    // The console's node may still be behind the journal.
    console_has_attempt(&mut browser(&cluster.consoles()[0], false), run).await;
    let under_way = log(run, 1, None).await;
    assert_eq!((under_way.text, under_way.next, under_way.ended), (first, 1, false));
    std::fs::write(&go, "").unwrap();

    let (end, _) = finished(&cluster, &mut agent, run, Duration::from_secs(60)).await;
    assert_eq!(end, RunEnd::Failed, "see {directory}");
    for attempt in [1, 2] {
        let deadline = Instant::now() + Duration::from_secs(10);
        while names(attempt).last().is_none_or(|last| last != "end") {
            assert!(Instant::now() < deadline, "attempt {attempt}'s log has no end, see {directory}:\n{}", agent.log());
            sleep(Duration::from_millis(50)).await;
        }
        let mut chunks = names(attempt);
        chunks.pop();
        let text: Vec<u8> = chunks
            .iter()
            .flat_map(|name| testing::object(&store, &bucket, &format!("{}{name}", prefix(attempt))))
            .collect();
        let said = testing::object(&store, &bucket, &format!("{}end", prefix(attempt)));
        let said: Json = serde_json::from_slice(&said).unwrap();
        assert_eq!(said, json!({"chunks": chunks.len(), "bytes": text.len(), "cut": false}));
        let whole = TaskLog {
            text: text.clone(),
            first: 0,
            next: u32::try_from(chunks.len()).unwrap(),
            ended: true,
            cut: false,
            bytes: text.len() as u64,
        };
        assert_eq!(log(run, attempt, None).await, whole);
        assert_eq!(log(run, attempt, Some(Where::From(0))).await, whole);
        let text = String::from_utf8(text).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines[..2], [format!("before the pause, attempt {attempt}").as_str(), "after the pause"], "{text}");
        assert!(lines[2].ends_with(" INFO e2e: told by logging"), "{text}");
        assert_eq!(lines[3], "Traceback (most recent call last):");
        assert_eq!(lines.last(), Some(&"RuntimeError: it fails on purpose, having said enough"));
    }
    let left = agent.stop();
    assert!(left.is_empty(), "left running: {left:?}, see {directory}");
    std::fs::remove_dir_all(&cluster.directory).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}

/// Returns once this console's node has the first attempt of `talk`, which its journal already has.
async fn console_has_attempt(console: &mut Browser, run: i64) {
    let deadline = Instant::now() + Duration::from_secs(20);
    let request = GetTaskLogRequest { run, task: "talk".into(), attempt: 1, r#where: None };
    while let Err(refused) = console.get_task_log(request.clone()).await {
        assert!(Instant::now() < deadline, "{refused}");
        sleep(Duration::from_millis(50)).await;
    }
}

// Command tasks.

/// The whole log of attempt 1 of `task`, once it has ended.
async fn stored_log(store: &(String, String, String), bucket: &str, flow: &str, run: i64, task: &str) -> String {
    let prefix = format!("logs/test/{flow}/{run}/{task}/1/");
    let deadline = Instant::now() + Duration::from_secs(20);
    while !testing::versions(store, bucket, &prefix).contains(&format!("{prefix}end")) {
        assert!(Instant::now() < deadline, "{task} has no whole log under {prefix}");
        sleep(Duration::from_millis(100)).await;
    }
    let mut chunks = testing::versions(store, bucket, &prefix);
    chunks.retain(|key| !key.ends_with("/end"));
    chunks.dedup();
    testing::lines(store, bucket, &chunks)
}

/// A command in the pool's image, between two Python tasks: it is given the first one's value and the second is given
/// its own. With the store, what it printed is in its attempt's log, and a table passes through a command by reference.
#[tokio::test(flavor = "multi_thread")]
async fn a_command_task_takes_a_value_from_a_python_task_and_gives_one_to_the_next() {
    let store = store();
    let bucketed = store.as_ref().map(|store| bucket(store, "e2e-command"));
    let mut env = bucketed.as_ref().map_or_else(Vec::new, |(_, env)| env.clone());
    env.push(shell_listed());
    let Some((cluster, mut agent)) = start("py_cmd", 4, GRACE, &env).await else { return };
    let addresses = cluster.addresses();
    let run = trigger_with(&addresses, "commands", "one", "").await.run;
    let (end, journal) = finished(&cluster, &mut agent, run, Duration::from_secs(60)).await;
    let directory = cluster.directory.display().to_string();
    assert_eq!(end, RunEnd::Succeeded, "see {directory}:\n{}", agent.output());
    // n = 5 -> double 10 -> the command 11; total = 10 + 11.
    let results = results(&journal, &registered(&journal, "commands"), run);
    assert_eq!((&results["add_one"], &results["total"]), (&(1, json!(11)), &(1, json!(21))));
    assert_eq!(std::fs::read_dir(agent.directory.join("work")).unwrap().count(), 0, "an attempt left its directory");

    if let (Some(store), Some((bucket, _))) = (&store, &bucketed) {
        let log = stored_log(store, bucket, "commands", run, "add_one").await;
        assert_eq!(log, "the command got 10\n");

        let run = trigger_with(&addresses, "commands_by_ref", "one", r#"{"n": 3}"#).await.run;
        let (end, journal) = finished(&cluster, &mut agent, run, Duration::from_secs(60)).await;
        assert_eq!(end, RunEnd::Succeeded, "see {directory}:\n{}", agent.output());
        let flow = registered(&journal, "commands_by_ref");
        let object = |task: &str| match succeeded(&journal, &flow, run, task).unwrap().as_slice() {
            [Value::Ref(stored)] => {
                let key = stored.uri.strip_prefix(&format!("s3://{bucket}/")).unwrap().to_owned();
                (testing::object(store, bucket, &key), stored.schema.clone())
            }
            other => panic!("{task} returned {other:?}"),
        };
        assert_eq!(object("copy_rows"), object("write_sales"), "the command did not store what it was given");
        let counted = succeeded(&journal, &flow, run, "count_sales").unwrap();
        assert!(matches!(&counted[..], [Value::Inline(read)] if read["count"] == 3), "{counted:?}");
    }
    let left = agent.stop();
    assert!(left.is_empty(), "left running: {left:?}, see {directory}");
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

/// The commands of the flows here are shell scripts, so that one module holds them. A shell is what an operator must
/// not list: whoever publishes a flow could then run anything.
fn shell_listed() -> (&'static str, String) {
    ("OSTRO_COMMANDS", "sh".into())
}

/// Nothing of a command runs on a worker whose operator did not list its program: the script of `command_sleeps` would
/// first of all write a file.
#[tokio::test(flavor = "multi_thread")]
async fn a_command_task_does_not_run_where_its_program_is_not_listed() {
    let pids = std::env::temp_dir().join(format!("ostro_unlisted_pids_{}", std::process::id()));
    drop(std::fs::remove_file(&pids));
    // Empty, as unset, whatever the environment of the test holds.
    let env = [("OSTRO_E2E_PIDS", pids.display().to_string()), ("OSTRO_COMMANDS", String::new())];
    let Some((cluster, mut agent)) = start("py_cmdlist", 4, GRACE, &env).await else { return };
    let addresses = cluster.addresses();
    enable_feature(&addresses, "failure-cause").await;
    let run = trigger_with(&addresses, "command_sleeps", "one", "").await.run;
    let (end, journal) = finished(&cluster, &mut agent, run, Duration::from_secs(60)).await;
    let directory = cluster.directory.display().to_string();
    assert_eq!(end, RunEnd::Failed, "see {directory}:\n{}", agent.output());
    let failed = failures(&journal, &registered(&journal, "command_sleeps"), run, "sleeper");
    let reason = "this worker does not run the program `sh`: its operator lists the programs a task may run in \
                  OSTRO_COMMANDS";
    assert_eq!(failed, [(Cause::User, None, Some(reason.to_owned()))]);
    assert!(!pids.exists(), "the command ran");
    let left = agent.stop();
    assert!(left.is_empty(), "left running: {left:?}, see {directory}");
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

/// Whether the process is there and has not ended.
fn alive(pid: &str) -> bool {
    let output = Command::new("ps").args(["-o", "stat=", "-p", pid]).output().unwrap();
    let state = String::from_utf8_lossy(&output.stdout);
    !state.trim().is_empty() && !state.trim_start().starts_with('Z')
}

/// The two processes a command of the flows says it is, once it has said so.
async fn said_pids(agent: &mut RealAgent, pids: &Path) -> Vec<String> {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !pids.exists() {
        agent.check_alive();
        assert!(Instant::now() < deadline, "the command did not start:\n{}\n{}", agent.log(), agent.output());
        sleep(Duration::from_millis(50)).await;
    }
    let started = std::fs::read_to_string(pids).unwrap();
    let started: Vec<String> = started.split_whitespace().map(str::to_owned).collect();
    assert_eq!(started.len(), 2, "{started:?}");
    started
}

async fn all_end(pids: &[String]) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while pids.iter().any(|pid| alive(pid)) {
        assert!(Instant::now() < deadline, "still running: {pids:?}");
        sleep(Duration::from_millis(50)).await;
    }
}

/// A command that exits with a status fails its task and says which; one that still runs when its run is cancelled is
/// ended, with what it started, and so is one past its timeout that ignores the soft signal, which needs the kill.
#[tokio::test(flavor = "multi_thread")]
async fn a_command_task_fails_with_its_commands_status_and_ends_with_its_run() {
    let pids = std::env::temp_dir().join(format!("ostro_command_pids_{}", std::process::id()));
    drop(std::fs::remove_file(&pids));
    let env = [("OSTRO_E2E_PIDS", pids.display().to_string()), shell_listed()];
    let Some((cluster, mut agent)) = start("py_cmdend", 4, GRACE, &env).await else { return };
    let addresses = cluster.addresses();
    enable_feature(&addresses, "failure-cause").await;
    let run = trigger_with(&addresses, "exits_three", "one", "").await.run;
    let (end, journal) = finished(&cluster, &mut agent, run, Duration::from_secs(60)).await;
    let directory = cluster.directory.display().to_string();
    assert_eq!(end, RunEnd::Failed, "see {directory}:\n{}", agent.output());
    let failed = failures(&journal, &registered(&journal, "exits_three"), run, "exit_three");
    let status = Some("the command exited with status 3".to_owned());
    assert_eq!(failed, [(Cause::User, None, status)]);

    let run = trigger_with(&addresses, "command_sleeps", "one", "").await.run;
    let started = said_pids(&mut agent, &pids).await;
    assert!(started.iter().all(|pid| alive(pid)), "the test needs a command that still runs");
    ask(&addresses, |mut c| async move { c.cancel(CancelRequest { run }).await }).await;
    let (end, _) = finished(&cluster, &mut agent, run, Duration::from_secs(60)).await;
    assert_eq!(end, RunEnd::Cancelled, "see {directory}");
    all_end(&started).await;

    std::fs::remove_file(&pids).unwrap();
    let run = trigger_with(&addresses, "command_ignores_the_soft_signal", "one", "").await.run;
    let started = said_pids(&mut agent, &pids).await;
    let (end, _) = finished(&cluster, &mut agent, run, Duration::from_secs(60)).await;
    assert_eq!(end, RunEnd::Failed, "see {directory}:\n{}", agent.output());
    all_end(&started).await;
    // No attempt's directory stays: the runner host removes what a killed task process left.
    let work = agent.directory.join("work");
    let deadline = Instant::now() + Duration::from_secs(10);
    while std::fs::read_dir(&work).unwrap().count() > 0 {
        assert!(Instant::now() < deadline, "a directory stays in {}", work.display());
        sleep(Duration::from_millis(50)).await;
    }
    let left = agent.stop();
    assert!(left.is_empty(), "left running: {left:?}, see {directory}");
    std::fs::remove_file(&pids).unwrap();
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

// Secrets.

/// Every file under `directory`, with what is in it.
fn files(directory: &Path) -> Vec<(String, Vec<u8>)> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(directory).unwrap().flatten() {
        let (path, kind) = (entry.path(), entry.file_type().unwrap());
        if kind.is_dir() {
            found.extend(files(&path));
        } else if kind.is_file() {
            found.push((path.display().to_string(), std::fs::read(&path).unwrap_or_default()));
        }
    }
    found
}

/// Every row of every table of a database, as text: bytes in it are in hexadecimal.
async fn rows(db: &sqlx::PgPool) -> Vec<(String, Vec<u8>)> {
    let sql = "select format('%I.%I', table_schema, table_name) from information_schema.tables \
               where table_type = 'BASE TABLE' and table_schema not in ('pg_catalog', 'information_schema')";
    let tables: Vec<String> = sqlx::query_scalar(sql).fetch_all(db).await.unwrap();
    let mut found = Vec::new();
    for table in tables {
        let sql = sqlx::AssertSqlSafe(format!("select coalesce(string_agg(t::text, E'\\n'), '') from {table} t"));
        let text: String = sqlx::query_scalar(sql).fetch_one(db).await.unwrap();
        found.push((table, text.into_bytes()));
    }
    found
}

/// A flow prints its secrets, gives them as the reason of a failure and returns them, in Python and in a command, on a
/// real agent. Nothing that the system keeps or answers has any of it: the journal, the snapshots and the history, the
/// store, the agent's directory, every log at its most talkative, and every answer of a server.
#[tokio::test(flavor = "multi_thread")]
async fn no_secret_of_a_task_is_in_anything_that_is_kept_or_answered() {
    let Some(store) = store() else { return };
    let Some(python) = test_python() else { return };
    let Some(history) = HistoryDatabase::make("py_secret").await else { return };
    let (bucket, storage) = bucket(&store, "e2e-secrets");
    let app = app("py_secret");
    let mut env = vec![("OSTRO_CONSOLE_DIR", app.to_str().unwrap()), ("OSTRO_HISTORY_URL", history.url.as_str())];
    env.extend([("OSTRO_SNAPSHOT_SECS", "1"), ("RUST_LOG", "debug")]);
    env.extend(storage.iter().map(|(name, value)| (*name, value.as_str())));
    let Some(cluster) = Cluster::start("py_secret", &env).await else { return };
    let addresses = cluster.addresses();
    let directory = cluster.directory.display().to_string();

    // Letters and digits alone, which every way to write a text down leaves as they are.
    let [first, second, password] = [random(), random(), random()];
    let parts = [&first, &second, &password].map(|part| [&part[..12], &part[part.len() - 12..]]);
    let parts: Vec<String> = parts.as_flattened().iter().map(|part| (*part).to_owned()).collect();
    let hex = |text: &str| text.bytes().map(|byte| format!("{byte:02x}")).collect::<String>();
    let parts: Vec<String> = parts.iter().cloned().chain(parts.iter().map(|part| hex(part))).collect();
    let holds = |bytes: &[u8]| parts.iter().any(|part| bytes.windows(part.len()).any(|found| found == part.as_bytes()));
    let secrets = app.join("secrets/test");
    std::fs::create_dir_all(&secrets).unwrap();
    std::fs::write(secrets.join("key"), format!("{first}\n{second}\n")).unwrap();
    std::fs::write(secrets.join("crm"), format!("https://ann:{password}%2Fx@example.com\n")).unwrap();

    let (flows, _) = compile(&python, "tests.flows.told_secrets", POOL, &cluster.directory.join("ir"));
    let ir = flows["told"].clone();
    let refused = control::PutFlowRequest { ir_json: ir.clone() };
    let refused = ask(&addresses, async |mut client| match client.put_flow(refused.clone()).await {
        Ok(_) => Ok(tonic::Response::new("it was taken".to_owned())),
        Err(status) if status.code() == tonic::Code::FailedPrecondition => {
            Ok(tonic::Response::new(status.message().into()))
        }
        Err(status) => Err(status),
    });
    let refused: String = refused.await;
    assert_eq!(refused, "the feature secrets is not enabled on this cluster");
    for feature in ["failure-cause", "secrets"] {
        enable_feature(&addresses, feature).await;
    }
    put_flow(&addresses, ir).await;

    let go = app.join("go");
    let mut settings = storage.clone();
    settings.extend([
        ("OSTRO_SECRETS", "file".into()),
        ("OSTRO_SECRETS_DIR", app.join("secrets").display().to_string()),
        ("OSTRO_E2E_GO", go.display().to_string()),
        ("RUST_LOG", "debug".into()),
        shell_listed(),
    ]);
    let mut agent = RealAgent::start(&cluster, &python, "tests.flows.told_secrets", POOL, 4, GRACE, &settings);
    let run = trigger_with(&addresses, "told", "one", "").await.run;

    // While the task runs: its log on the worker's disk is the one place that has them.
    let mut console = browser(&cluster.consoles()[0], false);
    let request = |task: &str| GetTaskLogRequest { run, task: task.into(), attempt: 1, r#where: None };
    let deadline = Instant::now() + Duration::from_secs(60);
    let live = loop {
        if let Ok(log) = console.get_task_log(request("prints")).await {
            let log = log.into_inner();
            if log.text.ends_with(b"half ") {
                break log;
            }
        }
        agent.check_alive();
        assert!(Instant::now() < deadline, "no log of `prints`, see {directory}:\n{}", agent.log());
        sleep(Duration::from_millis(50)).await;
    };
    assert!(!live.ended && !holds(&live.text), "see {directory}");
    // The files of the command are among what its directory holds while it runs.
    while cluster.journal().await.iter().filter(|(_, fact)| matches!(fact, Fact::TaskFailed { .. })).count() < 3 {
        assert!(Instant::now() < deadline, "the three others did not fail, see {directory}:\n{}", agent.log());
        sleep(Duration::from_millis(50)).await;
    }
    let (raw, kept): (Vec<_>, Vec<_>) = files(&cluster.directory.join("a")).into_iter().partition(|(path, _)| {
        Path::new(path).parent().is_some_and(|parent| parent.ends_with("a/logs")) && !path.ends_with(".json")
    });
    assert!(raw.iter().any(|(_, text)| holds(text)), "the search finds them where they are: {raw:?}");
    for (path, text) in kept {
        assert!(!holds(&text), "{path} holds a secret while its task runs");
    }
    std::fs::write(&go, "").unwrap();

    let (end, journal) = finished(&cluster, &mut agent, run, Duration::from_secs(60)).await;
    assert_eq!(end, RunEnd::Failed, "see {directory}");
    let flow = registered(&journal, "told");
    let failed = |id: &str| {
        let failed = failures(&journal, &flow, run, id);
        let [(cause, None, Some(reason))] = &failed[..] else { panic!("{id}: {failed:?}, see {directory}") };
        (*cause, reason.clone())
    };
    assert_eq!(failed("raises"), (Cause::User, "RuntimeError: refused: *** and ***".into()));
    let (cause, reason) = failed("returns");
    assert_eq!(cause, Cause::User);
    assert!(reason.starts_with("output `return` holds the secret `crm` or its password"), "{reason}");
    let (_, reason) = failed("shows");
    assert!(reason.contains("status 3"), "{reason}");
    let login = succeeded(&journal, &flow, run, "prints").unwrap();
    assert!(matches!(&login[..], [Value::Inline(value)] if value == "ann"), "{login:?}");

    // All of it is kept by now: the whole logs, a snapshot and the history past the run's end.
    let mut logs = HashMap::new();
    for task in ["prints", "raises", "returns", "shows"] {
        stored_log(&store, &bucket, "told", run, task).await;
        let log = console.get_task_log(request(task)).await.unwrap().into_inner();
        logs.insert(task, String::from_utf8(log.text).unwrap());
    }
    let last = journal.iter().map(|(seq, _)| *seq).max().unwrap();
    history.reaches(last).await;
    while cluster.count("select coalesce(max(seq), 0) from snapshot").await < last {
        assert!(Instant::now() < deadline, "no snapshot past {last}, see {directory}");
        sleep(Duration::from_millis(50)).await;
    }
    let printed = "key *** password *** all ***\nhalf *** whole\nConnection(type='https', host='example.com', \
                   port=None, login='ann', schema='')\n";
    assert_eq!(logs["prints"], printed);
    assert!(logs["raises"].ends_with("RuntimeError: refused: *** and ***\n"), "{}", logs["raises"]);
    assert_eq!(logs["shows"].lines().next(), Some("from a command"));
    assert!(logs["shows"].contains("******"), "{}", logs["shows"]);

    let mut all: Vec<(String, Vec<u8>)> = Vec::new();
    all.extend(rows(&cluster.db).await);
    all.extend(rows(&history.db).await);
    let keys = testing::versions(&store, &bucket, "");
    assert!(keys.len() >= 8, "four logs and their ends: {keys:?}");
    all.extend(keys.into_iter().map(|key| {
        let object = testing::object(&store, &bucket, &key);
        (key, object)
    }));
    // The console's answers, each from the calls that a browser makes.
    let mut answers: Vec<(&str, String)> = Vec::new();
    for (task, log) in logs {
        answers.push(("GetTaskLog", log));
        let data = GetTaskDataRequest { run, task: task.into() };
        answers.push(("GetTaskData", format!("{:?}", console.get_task_data(data).await.unwrap())));
    }
    answers.push(("GetOverview", format!("{:?}", console.get_overview(GetOverviewRequest {}).await.unwrap())));
    let request = GetFlowRequest { flow: "told".into() };
    answers.push(("GetFlow", format!("{:?}", console.get_flow(request).await.unwrap())));
    let request = GetRunRequest { run, specs_of: String::new() };
    answers.push(("GetRun", format!("{:?}", console.get_run(request).await)));
    answers.push(("GetPastRun", format!("{:?}", console.get_past_run(GetPastRunRequest { run }).await.unwrap())));
    let request = ListEndedRunsRequest::default();
    answers.push(("ListEndedRuns", format!("{:?}", console.list_ended_runs(request).await.unwrap())));
    let request = GetRecentRunsRequest { flow: "told".into(), most: 50 };
    answers.push(("GetRecentRuns", format!("{:?}", console.get_recent_runs(request).await.unwrap())));
    let past = answers.iter().find(|(call, _)| *call == "GetPastRun").unwrap();
    assert!(past.1.contains("refused: *** and ***"), "the answer has the reason: {past:?}");
    // The commands' calls.
    let run_of = ask(&addresses, async |mut client| client.get_run(control::GetRunRequest { run }).await).await;
    answers.push(("control GetRun", format!("{run_of:?}")));
    let state = ask(&addresses, async |mut client| client.get_state(control::GetStateRequest {}).await).await;
    answers.push(("GetState", format!("{state:?}")));
    let agents = ask(&addresses, async |mut client| client.get_agents(control::GetAgentsRequest {}).await).await;
    answers.push(("GetAgents", format!("{agents:?}")));
    let audit = ask(&addresses, async |mut client| client.get_audit(control::GetAuditRequest::default()).await).await;
    answers.push(("GetAudit", format!("{audit:?}")));
    all.extend(answers.into_iter().map(|(call, answer)| (call.to_owned(), answer.into_bytes())));
    for (_, fact) in &journal {
        all.push(("a fact".into(), format!("{fact:?}").into_bytes()));
    }

    // The logs of the servers and of the agent, and its whole directory: what a task wrote is gone once it is sent.
    let left = agent.stop();
    assert!(left.is_empty(), "left running: {left:?}, see {directory}");
    let kept = files(&cluster.directory);
    for name in ["server0.log", "server1.log", "server2.log", "agent.log"] {
        let (_, text) = kept.iter().find(|(path, _)| path.ends_with(name)).unwrap();
        assert!(String::from_utf8_lossy(text).contains("DEBUG"), "{name} is not at its most talkative");
    }
    all.extend(kept);
    for (place, text) in &all {
        assert!(!holds(text), "{place} holds a secret, see {directory}:\n{}", String::from_utf8_lossy(text));
    }
    std::fs::remove_dir_all(&cluster.directory).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}

/// As while the setting is rolled out: the agent without it is less loaded, and does not take a task that it could only
/// fail. The task waits while that one is alone, and ends well on the agent that can read its secrets.
#[tokio::test(flavor = "multi_thread")]
async fn a_task_with_secrets_waits_for_the_agent_of_its_pool_that_can_read_them() {
    const WITH: &str = "tests.flows.with_secrets";
    let Some(python) = test_python() else { return };
    let app = app("py_rollout");
    let env = [("OSTRO_CONSOLE_DIR", app.to_str().unwrap())];
    let Some(cluster) = Cluster::start("py_rollout", &env).await else { return };
    let addresses = cluster.addresses();
    let directory = cluster.directory.display().to_string();
    let secrets = app.join("secrets/sales");
    std::fs::create_dir_all(&secrets).unwrap();
    std::fs::write(secrets.join("crm"), "https://ann:made-up@example.com\n").unwrap();
    std::fs::write(secrets.join("warehouse"), "made-up\n").unwrap();
    for feature in ["failure-cause", "secrets"] {
        enable_feature(&addresses, feature).await;
    }
    let (flows, _) = compile(&python, WITH, POOL, &cluster.directory.join("ir"));
    put_flow(&addresses, flows["reads_secrets"].clone()).await;

    let mut without = RealAgent::start_as(&cluster, "without", &python, WITH, POOL, 8, GRACE, &[]);
    let run = trigger_with(&addresses, "reads_secrets", "one", "").await.run;
    let mut console = browser(&cluster.consoles()[0], false);
    let missing = FeatureMissing { pool: POOL.into(), feature: "secrets".into(), connected: 1 };
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let request = GetRunRequest { run, specs_of: String::new() };
        let page = console.get_run(request).await.map(tonic::Response::into_inner);
        if page.as_ref().is_ok_and(|page| format!("{page:?}").contains(&format!("{missing:?}"))) {
            break;
        }
        assert!(Instant::now() < deadline, "the page does not say what is missing: {page:?}, see {directory}");
        sleep(Duration::from_millis(50)).await;
    }

    let settings = [("OSTRO_SECRETS", "file".into()), ("OSTRO_SECRETS_DIR", app.join("secrets").display().to_string())];
    let mut with = RealAgent::start_as(&cluster, "with", &python, WITH, POOL, 2, GRACE, &settings);
    let (end, journal) = finished(&cluster, &mut with, run, Duration::from_secs(60)).await;
    assert_eq!(end, RunEnd::Succeeded, "see {directory}:\n{}\n{}", without.log(), with.log());
    assert!(!journal.iter().any(|(_, fact)| matches!(fact, Fact::TaskFailed { .. })), "a try was lost: {journal:?}");
    without.check_alive();
    for agent in [without, with] {
        let left = agent.stop();
        assert!(left.is_empty(), "left running: {left:?}, see {directory}");
    }
    std::fs::remove_dir_all(&cluster.directory).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}

// Published code.

/// A flow of one task and the helper beside it that it imports, whose word the task returns. The limit is what holds a
/// run back across a publish.
const SHIPPED: &str = r#"from datetime import timedelta

from shipped_words import WORD

from ostro import Limit, flow, task


@task(timeout=timedelta(seconds=60), limits=[Limit("shipped-gate", 1)])
def say() -> str:
    return WORD


@flow(namespace="test")
def shipped() -> None:
    say()
"#;

fn write_shipped(directory: &Path, word: &str) {
    std::fs::create_dir_all(directory).unwrap();
    std::fs::write(directory.join("shipped_flow.py"), SHIPPED).unwrap();
    std::fs::write(directory.join("shipped_words.py"), format!("WORD = {word:?}\n")).unwrap();
}

/// Compiles the flow of the files in `source` for `pool` into `out`: with those files packed, or for an `image` that
/// has them. Returns the description's path.
fn compile_shipped(python: &str, source: &Path, image: Option<&str>, pool: &str, out: &Path) -> PathBuf {
    let mut command = Command::new(python);
    command.args(["-m", "ostro", "compile", "shipped_flow", "--pool", pool, "--out"]).arg(out);
    match image {
        Some(image) => command.args(["--image", image]).env("PYTHONPATH", source),
        None => command.arg("--code").arg(source),
    };
    let compiled = command.current_dir(python_project()).output().unwrap();
    let said = String::from_utf8_lossy(&compiled.stderr);
    assert!(compiled.status.success() && said.is_empty(), "{said}");
    out.join("shipped.json")
}

fn publish(cluster: &Cluster, file: &Path, storage: &[(&str, String)]) {
    let output = put_flow_command(cluster, file, storage);
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success() && said.is_empty(), "{said}");
}

/// The flow version the run is pinned to.
fn pinned(journal: &[(i64, Fact)], run: i64) -> String {
    let created = journal.iter().find_map(|(_, fact)| match fact {
        Fact::RunCreated { run: id, version, .. } if *id == run => Some(version.clone()),
        _ => None,
    });
    created.unwrap()
}

/// Every assignment of the run's tasks: its place in the journal, and the agent.
fn assignments(journal: &[(i64, Fact)], run: i64) -> Vec<(i64, &str)> {
    let assigned = journal.iter().filter_map(|(seq, fact)| match fact {
        Fact::TaskAssigned { token, agent, .. } if token.run == run => Some((*seq, agent.as_str())),
        _ => None,
    });
    assigned.collect()
}

/// The run succeeds with `word` from its one task, at the first attempt, which only agent `on` was given.
async fn says(cluster: &Cluster, agent: &mut RealAgent, run: i64, on: &str, word: &str) -> Vec<(i64, Fact)> {
    let (end, journal) = finished(cluster, agent, run, Duration::from_secs(60)).await;
    let directory = cluster.directory.display();
    assert_eq!(end, RunEnd::Succeeded, "see {directory}:\n{}\n{}", agent.log(), agent.output());
    let flow = journal.iter().find_map(|(_, fact)| match fact {
        Fact::FlowRegistered { flow, .. } if flow.version() == pinned(&journal, run) => Some(flow),
        _ => None,
    });
    assert_eq!(results(&journal, flow.unwrap(), run)["say"], (1, json!(word)), "see {directory}");
    let given: Vec<&str> = assignments(&journal, run).into_iter().map(|(_, agent)| agent).collect();
    assert_eq!(given, [on], "see {directory}");
    journal
}

/// The whole way: `compile --code`, `put-flow`, a leader, an agent that fetches the code, and the task's result. Both
/// agents' runner hosts could import modules of the same names that say something else. A changed helper published
/// again is what new runs say, with no agent restarted, and a run from before the publish still says what it did.
#[tokio::test(flavor = "multi_thread")]
async fn published_code_runs_from_compile_to_result_on_the_agent_that_allows_it() {
    let Some(store) = store() else { return };
    let Some(python) = test_python() else { return };
    // Here, so that a skip leaves no bucket and no directory behind.
    if std::env::var_os("TEST_DATABASE_URL").is_none() {
        return skip("TEST_DATABASE_URL is not set");
    }
    let (_, storage) = bucket(&store, "e2e-code");
    let app = app("py_code");
    let mut servers = vec![("OSTRO_CONSOLE_DIR", app.to_str().unwrap())];
    servers.extend(storage.iter().map(|(name, value)| (*name, value.as_str())));
    let Some(cluster) = Cluster::start("py_code", &servers).await else { return };
    let addresses = cluster.addresses();
    // Beside them are the agents' directories, each named as its agent.
    let (source, out, host) =
        (cluster.directory.join("src"), cluster.directory.join("ir"), cluster.directory.join("host"));
    write_shipped(&source, "of version one");
    write_shipped(&host, "of the host");
    let hosts = ("PYTHONPATH", host.to_str().unwrap().to_owned());
    let mut own = Command::new(&python);
    own.args(["-c", "import shipped_flow; print(shipped_flow.WORD)"]).current_dir(python_project());
    let told = own.env(hosts.0, &hosts.1).output().unwrap();
    assert_eq!(String::from_utf8_lossy(&told.stdout), "of the host\n", "{}", String::from_utf8_lossy(&told.stderr));
    // Also waits for a leader.
    set_limit(&addresses, "shipped-gate", 1).await;
    publish(&cluster, &compile_shipped(&python, &source, None, POOL, &out), &storage);

    // The hosts load `MODULE` alone, as a library: one that had loaded a module of the flow would refuse its code.
    let env = std::slice::from_ref(&hosts);
    // `bare`, the agent without the setting, has to sort before `code`: among equally loaded agents the leader takes the
    // first by name, so one that did not ask each agent for the feature would give `bare` the work.
    let mut bare = RealAgent::start_as(&cluster, "bare", &python, MODULE, POOL, 2, GRACE, env);
    let first = trigger(&addresses, "shipped", "one").await.run;
    let missing = FeatureMissing { pool: POOL.into(), feature: "code".into(), connected: 1 };
    let why = Some(Remark { why: Some(Why::FeatureMissing(missing)) });
    let mut console = browser(&cluster.consoles()[0], false);
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let answer = console.get_overview(GetOverviewRequest {}).await.map(tonic::Response::into_inner);
        let told = answer.as_ref().is_ok_and(|overview| {
            overview.runs.iter().any(|row| row.run == first && row.remark == why && row.rank == Rank::Ready as u32)
        });
        if told {
            break;
        }
        bare.check_alive();
        assert!(Instant::now() < deadline, "the console does not say which feature is missing: {answer:?}");
        sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(assignments(&cluster.journal().await, first), []);

    let mut env = storage.clone();
    env.extend([hosts.clone(), ("OSTRO_CODE", "yes".into())]);
    let mut coded = RealAgent::start_as(&cluster, "code", &python, MODULE, POOL, 2, GRACE, &env);
    says(&cluster, &mut coded, first, "code", "of version one").await;

    // A run of the first version, held back until the second is published.
    set_limit(&addresses, "shipped-gate", 0).await;
    let held = trigger(&addresses, "shipped", "held").await.run;
    write_shipped(&source, "of version two");
    publish(&cluster, &compile_shipped(&python, &source, None, POOL, &out), &storage);
    let new = trigger(&addresses, "shipped", "new").await.run;
    set_limit(&addresses, "shipped-gate", 1).await;
    says(&cluster, &mut coded, held, "code", "of version one").await;
    let journal = says(&cluster, &mut coded, new, "code", "of version two").await;
    assert_eq!(pinned(&journal, held), pinned(&journal, first));
    assert_ne!(pinned(&journal, new), pinned(&journal, first));
    let second = journal.iter().find_map(|(seq, fact)| match fact {
        Fact::FlowRegistered { flow, .. } if flow.version() == pinned(&journal, new) => Some(*seq),
        _ => None,
    });
    let (assigned, _) = assignments(&journal, held)[0];
    assert!(assigned > second.unwrap(), "the held run went out before the second version was there");
    bare.check_alive();
    coded.check_alive();

    let runs: u32 = std::env::var("CODE_RUNS").map_or(0, |text| text.parse().unwrap());
    if runs > 0 {
        let loaded = compile_shipped(&python, &source, Some("test"), "loaded", &cluster.directory.join("ir_loaded"));
        let mut ir: Json = serde_json::from_str(&std::fs::read_to_string(&loaded).unwrap()).unwrap();
        ir["id"] = json!("loaded");
        put_flow(&addresses, ir.to_string()).await;
        let mut env = storage.clone();
        env.push(("PYTHONPATH", source.to_str().unwrap().to_owned()));
        let mut host_loaded =
            RealAgent::start_as(&cluster, "loaded", &python, "shipped_flow", "loaded", 2, GRACE, &env);
        measure_published_code(
            &cluster,
            runs,
            [("shipped", "code", &mut coded), ("loaded", "loaded", &mut host_loaded)],
        )
        .await;
        let left = host_loaded.stop();
        assert!(left.is_empty(), "left running: {left:?}");
    }

    for agent in [bare, coded] {
        let left = agent.stop();
        assert!(left.is_empty(), "left running: {left:?}, see {}", cluster.directory.display());
    }
    std::fs::remove_dir_all(&cluster.directory).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}

/// From the trigger to the task's result, `runs` times each way, one run at a time and the two ways in turn: from the
/// journal's `RunCreated` to its `TaskSucceeded`, both on the database's clock. A first run each way is not counted.
async fn measure_published_code(cluster: &Cluster, runs: u32, mut ways: [(&str, &str, &mut RealAgent); 2]) {
    let addresses = cluster.addresses();
    let mut taken = [vec![], vec![]];
    for number in 0..=runs {
        for ((flow, on, agent), taken) in ways.iter_mut().zip(&mut taken) {
            let run = trigger(&addresses, flow, &format!("measured{number}")).await.run;
            let journal = says(cluster, agent, run, on, "of version two").await;
            let at = |wanted: &dyn Fn(&Fact) -> Option<i64>| journal.iter().find_map(|(_, fact)| wanted(fact)).unwrap();
            let created = at(&|fact| match fact {
                Fact::RunCreated { at, run: id, .. } if *id == run => Some(*at),
                _ => None,
            });
            let succeeded = at(&|fact| match fact {
                Fact::TaskSucceeded { at, token, .. } if token.run == run => Some(*at),
                _ => None,
            });
            if number > 0 {
                taken.push((succeeded - created) as f64);
            }
        }
    }
    let profile = if cfg!(debug_assertions) { "debug" } else { "release" };
    println!("{profile} build; ms from RunCreated to TaskSucceeded, {runs} runs each way");
    for ((flow, ..), taken) in ways.iter().zip(taken) {
        println!("{flow}: {taken:?}; {}", percentiles(taken.clone()));
    }
}
