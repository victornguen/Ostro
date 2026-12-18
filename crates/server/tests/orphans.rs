//! Invariant 9 with a process that a task starts through a shell, in its own group or in a session of its own.
//! Needs TEST_DATABASE_URL and OSTRO_TEST_PYTHON, as `python.rs`.
#![expect(clippy::unwrap_used, clippy::disallowed_types, reason = "a test stops at the first surprise")]

mod cluster;

use std::process::Command;
use std::time::{Duration, Instant};

use ostro_proto::{PutDagRequest, TriggerRequest};
use serde_json::json;
use tokio::time::sleep;

use crate::cluster::{Cluster, ask};

/// A task that starts `sleep` through a shell, in a session of its own if `ORPHAN_SESSION` is set, as a daemon would
/// be started, and then works for a long time.
const DAG: &str = r#"
import os
import subprocess
import time

from airflow.sdk import DAG, task

with DAG("orphans", schedule=None):

    @task
    def daemon():
        child = subprocess.Popen(["sh", "-c", "sleep 300; :"], start_new_session="ORPHAN_SESSION" in os.environ)
        with open(os.environ["ORPHAN_PIDS"], "a") as pids:
            pids.write(f"{child.pid}\n")
        time.sleep(300)

    daemon()
"#;

fn alive(pid: &str) -> bool {
    Command::new("kill").args(["-0", pid]).status().unwrap().success()
}

/// An exited child stays a zombie until it is waited for, and `kill -0` still finds a zombie.
fn exited(pid: u32) -> bool {
    let state = Command::new("ps").args(["-o", "stat=", "-p", &pid.to_string()]).output().unwrap();
    let state = String::from_utf8(state.stdout).unwrap();
    state.trim().is_empty() || state.trim().starts_with('Z')
}

#[tokio::test]
async fn inv9_a_process_that_a_task_started_through_a_shell_ends_before_the_attempt_counts_as_gone() {
    orphan("python_children", false).await;
}

#[tokio::test]
#[ignore = "fails: invariant 9 is broken by a process in its own session; the fix is a design decision for the owner"]
async fn inv9_a_process_that_a_task_started_in_its_own_session_ends_before_the_attempt_counts_as_gone() {
    orphan("python_orphans", true).await;
}

async fn orphan(name: &str, session: bool) {
    let Ok(python) = std::env::var("OSTRO_TEST_PYTHON") else {
        eprintln!("SKIPPED: OSTRO_TEST_PYTHON is not set");
        return;
    };
    let files = std::env::temp_dir().join(format!("ostro_{name}_{}", std::process::id()));
    drop(std::fs::remove_dir_all(&files));
    std::fs::create_dir_all(files.join("dags")).unwrap();
    std::fs::write(files.join("dags/orphans.py"), DAG).unwrap();
    let (dags, pids) = (files.join("dags"), files.join("pids"));
    let mut env = vec![
        ("OSTRO_PYTHON", python.as_str()),
        ("OSTRO_DAGS", dags.to_str().unwrap()),
        ("ORPHAN_PIDS", pids.to_str().unwrap()),
        ("AIRFLOW__WORKERS__MIN_HEARTBEAT_INTERVAL", "1"),
    ];
    if session {
        env.push(("ORPHAN_SESSION", "1"));
    }
    let Some(mut cluster) = Cluster::start(name, 1, &env).await else { return };
    let task = json!({"id": "daemon", "after": [], "pool": "default_pool", "pool_slots": 1, "priority": 1,
                      "retries": 0, "retry_delay_ms": 0, "retry_backoff": 1.0, "max_retry_delay_ms": null});
    let graph = json!({"format": 1, "dag_id": "orphans", "file": "orphans.py", "worker_group": "default",
                       "schedule": null, "catchup": false, "start_ms": null, "end_ms": null, "max_active_runs": 16,
                       "max_active_tasks": 16, "tasks": [task]});
    let dag = PutDagRequest { graph_json: graph.to_string(), version: "v1".into() };
    ask(&cluster.addresses(), |mut client| {
        let dag = dag.clone();
        async move { client.put_dag(dag).await }
    })
    .await;
    let run = TriggerRequest {
        dag_id: "orphans".into(),
        run_key: "manual__1".into(),
        logical_at: Some(1_767_225_600_000),
        conf_json: "{}".into(),
    };
    ask(&cluster.addresses(), |mut client| {
        let run = run.clone();
        async move { client.trigger(run).await }
    })
    .await;
    let deadline = Instant::now() + Duration::from_secs(120);
    let orphan = loop {
        if let Some(pid) = std::fs::read_to_string(&pids).unwrap_or_default().lines().next() {
            break pid.to_owned();
        }
        assert!(Instant::now() < deadline, "the task does not start, see {}", cluster.directory.display());
        sleep(Duration::from_millis(100)).await;
    };

    // The agent and its host die together: nobody is left to kill the task, only the SDK's supervisor stops it.
    let agent = cluster.agents[0].id().to_string();
    let host = Command::new("pgrep").args(["-P", &agent]).output().unwrap();
    let host = String::from_utf8(host.stdout).unwrap();
    assert!(Command::new("kill").arg("-9").arg(host.trim()).arg(&agent).status().unwrap().success());
    cluster.agents[0].kill();
    cluster.agents[0] = cluster.agent(0);

    let deadline = Instant::now() + Duration::from_secs(300);
    while cluster.count("select coalesce(sum(losses), 0)::bigint from task").await == 0 {
        assert!(Instant::now() < deadline, "the attempt is never lost, see {}", cluster.directory.display());
        // An agent that gives up waiting for the earlier processes exits, and a service manager starts it again.
        if exited(cluster.agents[0].id()) {
            cluster.agents[0] = cluster.agent(0);
        }
        sleep(Duration::from_millis(100)).await;
    }
    let survived = alive(&orphan);
    drop(Command::new("pkill").args(["-9", "-P", &orphan]).status());
    drop(Command::new("kill").args(["-9", &orphan]).status());
    assert!(!survived, "invariant 9: the attempt counts as gone while its process {orphan} lives");
    drop(cluster);
    drop(std::fs::remove_dir_all(files));
}
