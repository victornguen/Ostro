//! The real Task SDK under the real agent and server. Needs TEST_DATABASE_URL, and OSTRO_TEST_PYTHON: an interpreter
//! with the packages of `python/pyproject.toml`. On Linux the agent forks for each task, elsewhere it starts Python
//! anew, so only a run on Linux tests both ways.
#![allow(clippy::unwrap_used, clippy::panic, clippy::disallowed_types)]

mod cluster;

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use ostro_proto::{PutDagRequest, TriggerRequest};
use serde_json::{Value, json};
use tokio::time::sleep;

use crate::cluster::{Cluster, ask};

const CRM: &str =
    r#"{"conn_type": "http", "host": "crm.test", "login": "robot", "password": "not-a-secret", "port": 443}"#;

async fn start(name: &str, extra: &[(&str, &str)]) -> Option<Cluster> {
    let Ok(python) = std::env::var("OSTRO_TEST_PYTHON") else {
        eprintln!("SKIPPED: OSTRO_TEST_PYTHON is not set");
        return None;
    };
    let dags = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python/tests/sdk/dags");
    let mut env = vec![
        ("OSTRO_PYTHON", python.as_str()),
        ("OSTRO_DAGS", dags.to_str().unwrap()),
        ("OSTRO_CAPACITY", "8"),
        ("AIRFLOW_CONN_CRM", CRM),
        ("AIRFLOW_VAR_REGION", "north"),
        ("AIRFLOW__WORKERS__MIN_HEARTBEAT_INTERVAL", "1"),
    ];
    env.extend(extra);
    Cluster::start(name, 1, &env).await
}

fn task(id: &str, after: &[&str], extra: Value) -> Value {
    let mut task = json!({"id": id, "after": after, "pool": "default_pool", "pool_slots": 1, "priority": 1,
                          "retries": 0, "retry_delay_ms": 0, "retry_backoff": 1.0, "max_retry_delay_ms": null});
    task.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
    task
}

async fn put_dag(cluster: &Cluster, dag_id: &str, file: &str, tasks: Vec<Value>) {
    let graph = json!({"format": 1, "dag_id": dag_id, "file": file, "worker_group": "default", "schedule": null,
                       "catchup": false, "start_ms": null, "end_ms": null, "max_active_runs": 16,
                       "max_active_tasks": 16, "tasks": tasks});
    let dag = PutDagRequest { graph_json: graph.to_string(), version: "v1".into() };
    ask(&cluster.addresses(), |mut client| {
        let dag = dag.clone();
        async move { client.put_dag(dag).await }
    })
    .await;
}

async fn trigger(cluster: &Cluster, dag_id: &str, conf: Value) {
    trigger_at(cluster, dag_id, "manual__1", 1_767_225_600_000, conf).await;
}

async fn trigger_at(cluster: &Cluster, dag_id: &str, run_key: &str, logical_at: i64, conf: Value) {
    let request = TriggerRequest {
        dag_id: dag_id.into(),
        run_key: run_key.into(),
        logical_at: Some(logical_at),
        conf_json: conf.to_string(),
    };
    ask(&cluster.addresses(), |mut client| {
        let request = request.clone();
        async move { client.trigger(request).await }
    })
    .await;
}

type States = BTreeMap<String, (String, i64)>;

/// Waits for these tasks to reach these states on these tries.
async fn expect(cluster: &Cluster, dag_id: &str, expected: &[(&str, &str, i64)]) {
    let expected: States = expected.iter().map(|(id, state, n)| ((*id).into(), ((*state).into(), *n))).collect();
    let sql = "select g.value->>'id' || case when t.map < 0 then '' else '[' || t.map || ']' end, t.state, t.try_number
               from task t join run r on (r.shard, r.id) = (t.shard, t.run)
               join dag_version v on (v.shard, v.dag_id, v.version) = (r.shard, r.dag_id, r.version),
               jsonb_array_elements(v.graph->'tasks') with ordinality g
               where r.dag_id = $1 and g.ordinality = t.task + 1";
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut states = States::new();
    while Instant::now() < deadline {
        let rows: Vec<(String, String, i64)> = sqlx::query_as(sql).bind(dag_id).fetch_all(&cluster.db).await.unwrap();
        states = rows.into_iter().map(|(id, state, try_number)| (id, (state, try_number))).collect();
        if states == expected {
            return;
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("see {}\nexpected {expected:#?}\ngot {states:#?}", cluster.directory.display());
}

async fn xcoms(cluster: &Cluster, dag_id: &str) -> BTreeMap<String, Value> {
    let sql =
        "select g.value->>'id' || '.' || x.key || case when x.map < 0 then '' else '[' || x.map || ']' end, x.value
               from xcom x join task t using (shard, run, task, map) join run r on (r.shard, r.id) = (x.shard, x.run)
               join dag_version v on (v.shard, v.dag_id, v.version) = (r.shard, r.dag_id, r.version),
               jsonb_array_elements(v.graph->'tasks') with ordinality g
               where r.dag_id = $1 and g.ordinality = x.task + 1 and x.attempt = t.accepted";
    let rows: Vec<(String, String)> = sqlx::query_as(sql).bind(dag_id).fetch_all(&cluster.db).await.unwrap();
    rows.into_iter().map(|(name, value)| (name, serde_json::from_str(&value).unwrap())).collect()
}

/// When each process that ran `tick` was first and last alive.
fn ticks(cluster: &Cluster) -> Vec<(i64, i64)> {
    let mut found: BTreeMap<i64, (i64, i64)> = BTreeMap::new();
    for line in std::fs::read_to_string(cluster.directory.join("ticks")).unwrap_or_default().lines() {
        let (pid, at) = line.split_once(' ').unwrap();
        let at = at.parse().unwrap();
        found.entry(pid.parse().unwrap()).or_insert((at, at)).1 = at;
    }
    let mut spans: Vec<_> = found.into_values().collect();
    spans.sort_unstable();
    spans
}

async fn start_ticking(name: &str, seconds: u32, extra: &[(&str, &str)]) -> Option<Cluster> {
    let cluster = start(name, &[&[("TICKS", "ticks")], extra].concat()).await?;
    put_dag(&cluster, "ticks", "live.py", vec![task("first", &[], json!({})), task("tick", &["first"], json!({}))])
        .await;
    trigger(&cluster, "ticks", json!({"seconds": seconds})).await;
    let deadline = Instant::now() + Duration::from_secs(60);
    while ticks(&cluster).is_empty() {
        assert!(Instant::now() < deadline, "the task does not start, see {}", cluster.directory.display());
        sleep(Duration::from_millis(50)).await;
    }
    Some(cluster)
}

async fn losses(cluster: &Cluster) -> i64 {
    cluster.count("select coalesce(sum(losses), 0)::bigint from task").await
}

fn clean_up(cluster: Cluster) {
    let directory = cluster.directory.clone();
    drop(cluster);
    drop(std::fs::remove_dir_all(directory)); // the last processes may still write their logs
}

#[tokio::test]
async fn the_sdk_gets_from_the_agent_what_it_recorded_from_airflow() {
    let Some(cluster) = start("python_probe", &[]).await else { return };
    put_dag(&cluster, "other", "live.py", vec![task("only", &[], json!({}))]).await;
    let mut tasks = vec![
        task("produce", &[], json!({})),
        task("consume", &["produce"], json!({})),
        task("branch", &[], json!({})),
        task("left", &["branch"], json!({})),
        task("right", &["branch"], json!({})),
        task("items", &[], json!({})),
        task("each", &["items"], json!({"expand": [{"task": "items"}]})),
        task("total", &["each"], json!({})),
        task("retries", &[], json!({"retries": 2})),
    ];
    for id in ["bash", "fails", "slow", "skips", "reschedules", "defers", "triggers"] {
        tasks.push(task(id, &[], json!({})));
    }
    put_dag(&cluster, "probe", "probe.py", tasks).await;
    trigger(&cluster, "probe", json!({})).await;
    let ended = [
        ("produce", "success", 1),
        ("consume", "success", 1),
        ("bash", "success", 1),
        ("fails", "failed", 1),
        ("retries", "failed", 3),
        ("slow", "success", 1),
        ("skips", "skipped", 1),
        ("branch", "success", 1),
        ("left", "success", 1),
        ("right", "skipped", 1),
        ("reschedules", "sleeping", 1),
        ("defers", "running", 1),
        ("triggers", "success", 1),
        ("items", "success", 1),
        ("each", "expanded", 1),
        ("each[0]", "success", 1),
        ("each[1]", "success", 1),
        ("total", "success", 1),
    ];
    expect(&cluster, "probe", &ended).await;
    expect(&cluster, "other", &[("only", "success", 1)]).await;
    let xcoms = xcoms(&cluster, "probe").await;
    assert_eq!(xcoms["produce.return_value"], json!({"rows": [1, 2, 3]}));
    assert_eq!(xcoms["consume.extra"], json!("pushed by hand"));
    assert_eq!(xcoms["each.return_value[1]"], json!("bb"));
    assert_eq!(losses(&cluster).await, 0);
    clean_up(cluster);
}

#[tokio::test]
async fn deferred_rescheduled_and_unsupported_tasks_end_as_they_should() {
    let Some(cluster) = start("python_live", &[]).await else { return };
    let ended = [
        ("event", "success", 1),
        ("trigger_raises", "failed", 1),
        ("trigger_is_silent", "failed", 1),
        ("trigger_times_out", "failed", 1),
        ("trigger_succeeds", "success", 1),
        ("trigger_skips", "skipped", 1),
        ("trigger_fails", "failed", 1),
        ("standard_trigger", "success", 1),
        ("second_try", "success", 2),
        ("second_poke", "success", 1),
        ("large_xcom", "failed", 1),
        ("unsupported", "failed", 1),
        ("fresh_interpreter", "success", 1),
    ];
    let tasks = ended.map(|(id, ..)| match id {
        "second_try" => task(id, &[], json!({"retries": 1})),
        "fresh_interpreter" => task(id, &[], json!({"mode": "process"})),
        _ => task(id, &[], json!({})),
    });
    put_dag(&cluster, "live", "live.py", tasks.into()).await;
    trigger(&cluster, "live", json!({})).await;
    expect(&cluster, "live", &ended).await;
    let xcoms = xcoms(&cluster, "live").await;
    assert_eq!(xcoms["event.return_value"]["task"], "event");
    assert_eq!(xcoms["trigger_succeeds.return_value"], json!([1, 2, 3]));
    assert!(xcoms.contains_key("trigger_succeeds.before"), "{xcoms:?}");
    assert_eq!(xcoms["second_try.return_value"], 2);
    assert_eq!(xcoms["second_poke.return_value"], "done");
    assert!(!xcoms.contains_key("large_xcom.return_value"));
    assert_eq!(losses(&cluster).await, 0);
    let log = std::process::Command::new("grep")
        .args([
            "-rhoE",
            "Trigger failed|Trigger timeout|values over 64 KiB are not supported|does not support this call",
        ])
        .arg(cluster.directory.join("agent0/logs"))
        .output()
        .unwrap();
    let log = String::from_utf8(log.stdout).unwrap();
    for reason in ["Trigger failed", "Trigger timeout", "values over 64 KiB", "does not support this call"] {
        assert!(log.contains(reason), "the user is not told: {reason}");
    }
    clean_up(cluster);
}

#[tokio::test(flavor = "multi_thread")]
async fn tasks_can_ask_about_other_runs() {
    let Some(cluster) = start("python_asks", &[]).await else { return };
    let ended = [
        ("for_a_run", "success", 1),
        ("for_a_task", "success", 1),
        ("deferred", "success", 1),
        ("for_a_failure", "failed", 1),
    ];
    put_dag(&cluster, "other", "live.py", vec![task("only", &[], json!({}))]).await;
    put_dag(&cluster, "asks", "live.py", ended.map(|(id, ..)| task(id, &[], json!({}))).into()).await;
    trigger(&cluster, "asks", json!({})).await;
    trigger(&cluster, "other", json!({"a": 1})).await;
    expect(&cluster, "asks", &ended).await;

    put_dag(&cluster, "history", "live.py", vec![task("previous", &[], json!({}))]).await;
    let first = 1_767_225_600_000;
    for (run_key, at, expected) in [
        ("second", first + 86_400_000, json!([null, "None"])), // there is no earlier one yet
        ("first", first, json!([null, "None"])),
        ("third", first + 2 * 86_400_000, json!(["second", "2026-01-02 00:00:00+00:00"])),
    ] {
        trigger_at(&cluster, "history", run_key, at, json!({})).await;
        let sql = "select x.value from xcom x join run r on (r.shard, r.id) = (x.shard, x.run)
                   where r.run_key = $1 and r.state = 'success'";
        let deadline = Instant::now() + Duration::from_secs(60);
        let found: String = loop {
            match sqlx::query_scalar(sql).bind(run_key).fetch_optional(&cluster.db).await.unwrap() {
                Some(value) => break value,
                None => assert!(Instant::now() < deadline, "see {}", cluster.directory.display()),
            }
            sleep(Duration::from_millis(100)).await;
        };
        assert_eq!(serde_json::from_str::<Value>(&found).unwrap(), expected, "{run_key}");
    }
    clean_up(cluster);
}

/// Kills the agent under a running task and starts it again. With `host` the Python host dies in the same moment, so
/// nobody is left to kill the task, and only the SDK's own supervisor stops it.
async fn kill_agent(name: &str, host: bool) {
    let Some(mut cluster) = start_ticking(name, 8, &[]).await else { return };
    sleep(Duration::from_secs(1)).await;
    let agent = cluster.agents[0].id();
    let children = Command::new("pgrep").args(["-P", &agent.to_string()]).output().unwrap();
    let children = String::from_utf8(children.stdout).unwrap();
    if host {
        let mut kill = Command::new("kill");
        assert!(kill.arg("-9").arg(children.trim()).arg(agent.to_string()).status().unwrap().success());
    }
    cluster.agents[0].kill();
    cluster.agents[0] = cluster.agent(0);
    expect(&cluster, "ticks", &[("first", "success", 1), ("tick", "success", 1)]).await;
    let spans = ticks(&cluster);
    assert_eq!(spans.len(), 2, "the task was lost once");
    assert!(spans[0].1 < spans[1].0, "invariant 9: two attempts at once: {spans:?}");
    if host {
        assert!(spans[0].1 - spans[0].0 > 2000, "nobody was there to stop it at once: {spans:?}");
    }
    assert_eq!(losses(&cluster).await, 1);
    clean_up(cluster);
}

#[tokio::test]
async fn inv9_a_real_task_is_dead_before_a_restarted_agent_says_so() {
    kill_agent("python_agent", false).await;
}

#[tokio::test]
async fn inv9_a_real_task_stops_even_if_its_agent_and_host_die_together() {
    kill_agent("python_host", true).await;
}

#[tokio::test]
async fn inv8_a_real_task_survives_an_outage_and_reads_xcoms_after_it() {
    let Some(mut cluster) = start_ticking("python_outage", 4, &[]).await else { return };
    cluster.servers.iter_mut().for_each(cluster::Process::kill);
    sleep(Duration::from_secs(12)).await; // the task ends its loop and asks for an XCom that nobody can give
    cluster.servers = (0..3).map(|number| cluster.server(number)).collect();
    expect(&cluster, "ticks", &[("first", "success", 1), ("tick", "success", 1)]).await;
    assert_eq!(ticks(&cluster).len(), 1);
    assert_eq!(losses(&cluster).await, 0);
    clean_up(cluster);
}

#[tokio::test]
async fn inv9_an_agent_stops_its_tasks_when_the_core_is_away_for_too_long() {
    // The SDK sends SIGTERM, which plain Python code survives, and SIGKILL after this time, normally 60 s.
    let env = [("OSTRO_STOP_AFTER_S", "8"), ("AIRFLOW__CORE__KILLED_TASK_CLEANUP_TIME", "2")];
    let Some(mut cluster) = start_ticking("python_deadline", 25, &env).await else { return };
    cluster.servers.iter_mut().for_each(cluster::Process::kill);
    sleep(Duration::from_secs(20)).await;
    let spans = ticks(&cluster);
    sleep(Duration::from_secs(1)).await;
    assert_eq!(ticks(&cluster), spans, "still running");
    assert!(spans.len() == 1 && spans[0].1 - spans[0].0 < 20_000, "{spans:?}");
    cluster.servers = (0..3).map(|number| cluster.server(number)).collect();
    expect(&cluster, "ticks", &[("first", "success", 1), ("tick", "success", 1)]).await;
    assert_eq!(ticks(&cluster).len(), 2);
    clean_up(cluster);
}
