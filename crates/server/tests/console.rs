//! What the console needs of the nodes, asked of real processes.
#![allow(clippy::unwrap_used, clippy::panic)]

mod cluster;

use std::path::{Path, PathBuf};

use ostro_blob::testing::{self, store};
use ostro_blob::{MOST_CODE_BYTES, code_key, log_chunk, log_key, sha256};
use ostro_core::fact::{Fact, Trigger};
use ostro_core::model::RunId;
use ostro_proto::console::{
    self, CancelRequest, GetFlowRequest, GetOverviewRequest, GetPastRunRequest, GetRecentRunsRequest, GetRunRequest,
    GetSourceRequest, GetTaskDataRequest, GetTaskLogRequest, ListEndedRunsRequest, Rank, RunState, SetPausedRequest,
    TriggerRequest, remark::Why,
};
use ostro_proto::v2::{self as proto, AgentInfo, GetAgentsRequest, to_agent};
use serde_json::{Value as Json, json};
use tokio::time::{Duration, Instant, sleep};
use tonic::{Code, Status};

use crate::cluster::{
    Browser, CALLERS, Cluster, FakeAgent, HistoryDatabase, SERVER, TestAgent, app, browser, bucket, client,
    enable_feature, flow, history_seq, put_flow, put_flow_command, set_limit, trigger,
};

async fn cluster(name: &str, app: &Path) -> Option<Cluster> {
    Cluster::start(name, &[("OSTRO_CONSOLE_DIR", app.to_str().unwrap())]).await
}

/// The first overview of this console that is as wanted. A node may hand out one from before the latest change.
async fn overview(browser: &mut Browser, what: &str, wanted: impl Fn(&console::Overview) -> bool) -> console::Overview {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let answer = browser.get_overview(GetOverviewRequest {}).await.map(tonic::Response::into_inner);
        if let Ok(overview) = &answer
            && wanted(overview)
        {
            return answer.unwrap();
        }
        assert!(Instant::now() < deadline, "never {what}: {answer:?}");
        sleep(Duration::from_millis(20)).await;
    }
}

fn head(overview: &console::Overview) -> &console::Head {
    overview.head.as_ref().unwrap()
}

fn said(status: &Status) -> (Code, &str) {
    (status.code(), status.message())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_change_sent_to_a_standbys_console_is_the_leaders() {
    let app = app("changes");
    let Some(cluster) = cluster("changes", &app).await else { return };
    let addresses = cluster.addresses();
    let mut ir: serde_json::Value = serde_json::from_str(&flow("f", &[("a", &[])], None)).unwrap();
    ir["params"] = serde_json::json!({"day": {"type": {"type": "string"}}});
    ir["tasks"][0]["inputs"] = serde_json::json!([{"name": "of", "from": {"param": "day"}}]);
    put_flow(&addresses, ir.to_string()).await;
    let (leader, epoch) = cluster.lease().await.unwrap();

    // The leader's own console, and each standby's: one asked over HTTP/1.1, the other over HTTP/2.
    for (node, address) in addresses.iter().enumerate() {
        let mut browser = browser(&cluster.consoles()[node], node == (leader + 1) % 3);
        let first = overview(&mut browser, "listening", |_| true).await;
        let seen = head(&first);
        assert_eq!((&seen.node, &seen.leader, seen.epoch), (address, &addresses[leader], Some(epoch)));
        assert!(seen.now_ms >= seen.as_of_ms && seen.as_of_ms > 0, "{seen:?}");

        let key = format!("from{node}");
        let request =
            |params_json: &str| TriggerRequest { flow: "f".into(), key: key.clone(), params_json: params_json.into() };
        // Refused word for word as the leader refuses it, and without what is for the clients of `Control`.
        let direct = proto::TriggerRequest { flow: "f".into(), key: key.clone(), params_json: String::new() };
        let expected = client(&addresses[leader]).trigger(direct).await.unwrap_err();
        assert_eq!(said(&expected).0, Code::InvalidArgument);
        assert!(expected.message().contains("day"), "{expected}");
        let refused = browser.trigger(request("")).await.unwrap_err();
        assert_eq!(said(&refused), said(&expected));
        assert!(!refused.metadata().contains_key(ostro_proto::STANDBY), "{refused:?}");
        assert!(!refused.metadata().contains_key(ostro_proto::LEADER), "{refused:?}");

        let created = browser.trigger(request(r#"{"day": "x"}"#)).await.unwrap().into_inner();
        assert!(!created.existed);
        let again = browser.trigger(request(r#"{"day": "x"}"#)).await.unwrap().into_inner();
        assert_eq!((again.run, again.existed), (created.run, true));
        let seq = cluster.last_seq().await;
        let shown = overview(&mut browser, "past the trigger", |overview| head(overview).seq >= seq).await;
        let row = shown.runs.iter().find(|row| row.run == created.run).unwrap();
        assert_eq!((&row.flow, &row.key), (&"f".to_owned(), &key));
        let page = browser.get_flow(GetFlowRequest { flow: "f".into() }).await.unwrap().into_inner();
        assert_eq!((page.params[0].name.as_str(), page.head.unwrap().epoch), ("day", Some(epoch)));
        // From the node's own state: these keep no history.
        let request = GetTaskDataRequest { run: created.run, task: "a".into() };
        let data = browser.get_task_data(request).await.unwrap().into_inner();
        let value = Some(console::datum::Value::Json(r#""x""#.into()));
        assert_eq!(data.inputs, [console::Datum { name: "of".into(), value, left_out: false }]);
        assert!(!data.outputs_recorded && !data.from_history, "{data:?}");
        let request = GetSourceRequest { code_hash: sha256(b"never read") };
        let refused = browser.get_source(request).await.unwrap_err();
        let none = "this server has no object storage, so it has no source";
        assert_eq!(said(&refused), (Code::FailedPrecondition, none));

        let run = created.run;
        let page = browser.get_run(GetRunRequest { run, specs_of: String::new() }).await.unwrap().into_inner();
        assert_eq!((page.specs.len(), page.params.len()), (1, 1));
        let request = GetRunRequest { run, specs_of: page.version.clone() };
        let again = browser.get_run(request).await.unwrap().into_inner();
        assert_eq!((again.specs.len(), again.params.len(), again.tasks.len()), (0, 0, 1));
        assert_eq!(again.version, page.version);

        browser.cancel(CancelRequest { run: created.run }).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let page =
                browser.get_run(GetRunRequest { run: created.run, ..Default::default() }).await.unwrap().into_inner();
            if page.run.as_ref().unwrap().state() == console::RunState::Cancelled {
                assert_eq!(&page.head.unwrap().node, address);
                break;
            }
            assert!(Instant::now() < deadline, "{page:?}");
            sleep(Duration::from_millis(20)).await;
        }
        let expected = client(&addresses[leader]).cancel(proto::CancelRequest { run: created.run }).await.unwrap_err();
        let refused = browser.cancel(CancelRequest { run: created.run }).await.unwrap_err();
        assert_eq!((said(&refused), said(&refused).0), (said(&expected), Code::NotFound));

        let refused = browser.get_flow(GetFlowRequest { flow: "g".into() }).await.unwrap_err();
        assert_eq!(refused.code(), Code::NotFound);
        assert_eq!(
            browser.get_run(GetRunRequest { run: 1 << 60, ..Default::default() }).await.unwrap_err().code(),
            Code::NotFound
        );
    }
    std::fs::remove_dir_all(&cluster.directory).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}

/// What the command line says, with whether it succeeded.
#[allow(clippy::disallowed_types)] // runs the server's command line, as the test kit does
fn command(servers: &[String], arguments: &[&str]) -> (bool, String) {
    let mut command = std::process::Command::new(SERVER);
    for name in CALLERS {
        command.env_remove(name);
    }
    let output = command.args(arguments).env("OSTRO_SERVERS", servers.join(",")).output().unwrap();
    (output.status.success(), String::from_utf8_lossy(&output.stderr).into_owned())
}

/// Answers as a server of a build from before every call: UNIMPLEMENTED, and no words.
async fn older_node() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let incoming = tonic::transport::server::TcpIncoming::from(listener);
    let server = tonic::transport::Server::builder().add_routes(tonic::service::Routes::default());
    tokio::spawn(server.serve_with_incoming(incoming));
    address
}

/// In the middle of an upgrade. The end-to-end test below has such a node before the one that leads.
#[tokio::test(flavor = "multi_thread")]
async fn the_command_line_says_what_an_older_build_cannot_do() {
    let older = older_node().await;
    let pause = "pause a schedule";
    for (arguments, cannot) in [
        (&["pause", "f"][..], pause),
        (&["resume", "f"], pause),
        (&["audit"], "say who did what"),
        (&["cleanup", "--dry-run"], "remove old data on request"),
    ] {
        let (succeeded, told) = command(std::slice::from_ref(&older), arguments);
        let why = format!("the leader runs an older build, which cannot {cannot}");
        assert!(!succeeded && told.contains(&why), "{told}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_schedule_paused_at_a_standbys_console_stays_paused_until_it_is_resumed() {
    let app = app("paused");
    let Some(cluster) = cluster("paused", &app).await else { return };
    let addresses = cluster.addresses();
    let every_second = |version: &str| {
        let mut ir: Json = serde_json::from_str(&flow("f", &[("a", &[])], None)).unwrap();
        ir["schedule"] = json!({"kind": "every", "ms": 1000, "anchor": 0, "interval": false});
        ir["catch_up"] = json!({"all": {"window_ms": 3_600_000}});
        ir["version"] = version.into();
        ir.to_string()
    };
    put_flow(&addresses, every_second("v1")).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let mut browser = browser(&cluster.consoles()[(leader + 1) % 3], false);
    let set = |flow: &str, paused| SetPausedRequest { flow: flow.into(), paused };
    let created = |overview: &console::Overview| !overview.runs.is_empty() && overview.flows[0].next_due_ms.is_some();
    let seen = overview(&mut browser, "a scheduled run", created).await;
    assert!(!seen.flows[0].paused);

    // Off, the feature refuses it everywhere in the same words, and nothing is recorded.
    let refused = browser.set_paused(set("f", true)).await.unwrap_err();
    let off = "the feature schedule-pause is not enabled on this cluster";
    assert_eq!(said(&refused), (Code::FailedPrecondition, off));
    assert!(!refused.metadata().contains_key(ostro_proto::STANDBY), "{refused:?}");
    let direct = proto::SetPausedRequest { flow: "f".into(), paused: true };
    let refused = client(&addresses[leader]).set_paused(direct).await.unwrap_err();
    assert_eq!(said(&refused), (Code::FailedPrecondition, off));
    for servers in [addresses.clone(), [vec![older_node().await], addresses.clone()].concat()] {
        let (succeeded, told) = command(&servers, &["pause", "f"]);
        assert!(!succeeded && told.contains(off), "{told}");
    }
    enable_feature(&addresses, "schedule-pause").await;
    let refused = browser.set_paused(set("g", true)).await.unwrap_err();
    assert_eq!(said(&refused), (Code::NotFound, "no flow of this name was ever published"));
    assert_eq!(cluster.count("select count(*) from fact where kind = 'schedule_paused'").await, 0);

    browser.set_paused(set("f", true)).await.unwrap();
    browser.set_paused(set("f", true)).await.unwrap(); // the state it is in
    let row = |overview: &console::Overview| overview.flows[0].clone();
    let seen = row(&overview(&mut browser, "paused", |seen| seen.flows[0].paused).await);
    assert_eq!((seen.active, seen.next_due_ms), (true, None));
    assert!(seen.schedule.is_some());
    let page = browser.get_flow(GetFlowRequest { flow: "f".into() }).await.unwrap().into_inner();
    let shown = page.flow.unwrap();
    assert_eq!((page.paused, shown.paused, shown.next_due_ms), (true, true, None));

    // Several due times pass, before and after the flow is published again. A run by hand is created all the same.
    sleep(Duration::from_secs(2)).await;
    put_flow(&addresses, every_second("v1")).await;
    put_flow(&addresses, every_second("v2")).await;
    let manual = trigger(&addresses, "f", "by hand").await.run;
    sleep(Duration::from_secs(3)).await;
    let seen = row(&overview(&mut browser, "published again", |seen| seen.flows[0].version == "v2").await);
    assert_eq!((seen.paused, seen.active, seen.next_due_ms), (true, true, None));

    assert_eq!(command(&addresses, &["resume", "f"]), (true, String::new()));
    let resumed = |seen: &console::Overview| !seen.flows[0].paused && seen.flows[0].next_due_ms.is_some();
    overview(&mut browser, "resumed", resumed).await;
    let deadline = Instant::now() + Duration::from_secs(20);
    let journal = loop {
        let journal = cluster.journal().await;
        let end = journal.iter().rposition(|(_, fact)| matches!(fact, Fact::SchedulePaused { .. })).unwrap();
        if journal[end..].iter().filter(|(_, fact)| matches!(fact, Fact::Fired { .. })).count() >= 2 {
            break journal;
        }
        assert!(Instant::now() < deadline, "the schedule never went on");
        sleep(Duration::from_millis(50)).await;
    };
    let turns: Vec<_> = journal
        .iter()
        .enumerate()
        .filter_map(|(at, (_, fact))| match fact {
            Fact::SchedulePaused { at: time, paused, .. } => Some((at, *time, *paused)),
            _ => None,
        })
        .collect();
    let [(from, _, true), (to, resumed_at, false)] = turns[..] else { panic!("{turns:?}") };
    let of_schedule =
        |fact: &Fact| matches!(fact, Fact::Fired { .. } | Fact::RunCreated { trigger: Trigger::Schedule, .. });
    assert!(journal[from..to].iter().all(|(_, fact)| !of_schedule(fact)), "{:?}", &journal[from..to]);
    assert!(journal[from..to].iter().any(|(_, fact)| matches!(fact, Fact::RunCreated { run, .. } if *run == manual)));
    let first = journal[to..].iter().find_map(|(_, fact)| match fact {
        Fact::Fired { due, .. } => Some(*due),
        _ => None,
    });
    assert_eq!(first, Some(resumed_at - resumed_at % 1000 + 1000), "the first due time after the resume");
    std::fs::remove_dir_all(&cluster.directory).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}

/// Killed, not told to stop, so the lease still names it for a while and nobody follows it at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_standby_answers_without_the_leader_and_says_so() {
    let app = app("alone");
    let Some(mut cluster) = cluster("alone", &app).await else { return };
    let addresses = cluster.addresses();
    let _agent = FakeAgent::attach(&addresses, "fake", 3).await;
    let (leader, epoch) = cluster.lease().await.unwrap();
    let mut browser = browser(&cluster.consoles()[(leader + 1) % 3], false);
    let with = |overview: &console::Overview| {
        let agents: Vec<_> = overview.pools.iter().flat_map(|pool| &pool.agents).collect();
        head(overview).agents_known && agents.iter().any(|agent| agent.name == "fake" && agent.connected)
    };
    overview(&mut browser, "with the leader's agents", with).await;

    cluster.servers[leader].kill();
    let refused = browser.trigger(TriggerRequest { flow: "f".into(), key: "k".into(), ..Default::default() }).await;
    let refused = refused.unwrap_err();
    let message = format!("the leader at {} did not answer, and nothing was changed", addresses[leader]);
    assert_eq!(said(&refused), (Code::Unavailable, message.as_str()));
    assert!(!refused.metadata().contains_key(ostro_proto::STANDBY), "{refused:?}");
    let alone = overview(&mut browser, "without agents", |overview| !head(overview).agents_known).await;
    let seen = head(&alone);
    assert_eq!((seen.epoch, &seen.leader), (Some(epoch), &addresses[leader]), "its lease has not run out yet");
    assert!(alone.pools.iter().all(|pool| pool.agents.is_empty()), "{:?}", alone.pools);

    let (next, epoch) = cluster.leader(epoch).await;
    let led = overview(&mut browser, "with the next leader", |overview| {
        head(overview).agents_known && head(overview).epoch == Some(epoch)
    });
    assert_eq!(head(&led.await).leader, addresses[next]);
    std::fs::remove_dir_all(&cluster.directory).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}

#[test]
#[allow(clippy::disallowed_types)] // starts servers, as the test kit does
fn a_console_that_could_not_work_or_is_open_unasked_stops_the_start() {
    let app = app("settings");
    let empty = app.join("empty");
    std::fs::create_dir_all(&empty).unwrap();
    let (app_dir, empty) = (app.to_str().unwrap(), empty.to_str().unwrap());
    let cases: [(&[(&str, &str)], &str); 6] = [
        (&[("OSTRO_S3_BUCKET", "b")], "set every storage setting or none"),
        (&[("OSTRO_CONSOLE_LISTEN", "127.0.0.1:0")], "OSTRO_CONSOLE_DIR is not set"),
        (&[("OSTRO_CONSOLE_LISTEN", "127.0.0.1:0"), ("OSTRO_CONSOLE_DIR", empty)], "no index.html"),
        (&[("OSTRO_CONSOLE_LISTEN", "0.0.0.0:0"), ("OSTRO_CONSOLE_DIR", app_dir)], "needs OSTRO_NO_AUTH=yes"),
        (&[("OSTRO_CONSOLE_LISTEN", "nowhere"), ("OSTRO_CONSOLE_DIR", app_dir)], "OSTRO_CONSOLE_LISTEN"),
        (
            &[("OSTRO_CONSOLE_LISTEN", "127.0.0.1:0"), ("OSTRO_CONSOLE_DIR", app_dir), ("OSTRO_CONSOLE_HOSTS", " , ")],
            "OSTRO_CONSOLE_HOSTS names no host",
        ),
    ];
    for (settings, why) in cases {
        // Refused before it looks for the database, which is not there.
        let mut command = std::process::Command::new(SERVER);
        command.arg("serve").env("OSTRO_DATABASE_URL", "postgres://127.0.0.1:1/none");
        for name in ostro_blob::VARIABLES.iter().chain(&CALLERS) {
            command.env_remove(name);
        }
        let output = command.envs(settings.iter().copied()).output().unwrap();
        let error = String::from_utf8_lossy(&output.stderr).into_owned();
        assert!(!output.status.success() && error.contains(why), "{settings:?}: {error}");
    }
    std::fs::remove_dir_all(&app).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::disallowed_types)] // starts servers, as the test kit does
async fn a_port_that_is_taken_is_named_with_its_setting() {
    let app = app("taken");
    let Some(cluster) = cluster("taken", &app).await else { return };
    // Held by the test, so that no server can get it.
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let taken = held.local_addr().unwrap().to_string();
    for (setting, other) in [("OSTRO_LISTEN", "OSTRO_CONSOLE_LISTEN"), ("OSTRO_CONSOLE_LISTEN", "OSTRO_LISTEN")] {
        let mut command = std::process::Command::new(SERVER);
        command.arg("serve").env("OSTRO_DATABASE_URL", &cluster.url).env("OSTRO_CONSOLE_DIR", &app);
        for name in CALLERS {
            command.env_remove(name);
        }
        let output = command.env(setting, &taken).env(other, "127.0.0.1:0").output().unwrap();
        let error = String::from_utf8_lossy(&output.stderr).into_owned();
        assert!(!output.status.success() && error.contains(&format!("Error: {setting} {taken}")), "{error}");
        assert!(error.contains("in use"), "{error}");
    }
    std::fs::remove_dir_all(&cluster.directory).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}

/// A task's log is in object storage and the task in every node's state: the leader and the standbys give the same.
#[tokio::test(flavor = "multi_thread")]
async fn every_node_gives_a_tasks_log() {
    let Some(store) = store() else { return };
    let app = app("logs");
    let (name, storage) = bucket(&store, "console-log");
    let mut env = vec![("OSTRO_CONSOLE_DIR", app.to_str().unwrap())];
    env.extend(storage.iter().map(|(name, value)| (*name, value.as_str())));
    let Some(cluster) = Cluster::start("logs", &env).await else { return };
    let addresses = cluster.addresses();
    let _agent = FakeAgent::attach(&addresses, "fake", 3).await;
    put_flow(&addresses, flow("f", &[("a", &[])], None)).await;
    let run = trigger(&addresses, "f", "k").await.run;
    let key = log_key("test", "f", run, "a", 1, &log_chunk(0)).unwrap();
    testing::real(&store, &name).put(&key, b"printed\n".to_vec(), std::time::SystemTime::now()).await.unwrap();

    for console in cluster.consoles() {
        let mut browser = browser(&console, false);
        let request = GetTaskLogRequest { run, task: "a".into(), attempt: 1, r#where: None };
        let deadline = Instant::now() + Duration::from_secs(20);
        // A node may still be behind the journal, which has the task's assignment.
        let log = loop {
            match browser.get_task_log(request.clone()).await {
                Ok(answer) => break answer.into_inner(),
                Err(refused) => assert!(Instant::now() < deadline, "{console}: {refused}"),
            }
            sleep(Duration::from_millis(50)).await;
        };
        assert_eq!((&log.text[..], log.first, log.next, log.ended), (&b"printed\n"[..], 0, 1, false), "{console}");
    }
    std::fs::remove_dir_all(&cluster.directory).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}

/// Packed code waits for an agent that says it can run it, and every node's console says so. An agent of a build from
/// before the features, which says nothing, gets the other work meanwhile.
#[tokio::test(flavor = "multi_thread")]
async fn packed_code_waits_for_an_agent_with_the_feature_and_the_console_says_so() {
    let app = app("features");
    let Some(cluster) = cluster("features", &app).await else { return };
    let addresses = cluster.addresses();
    let image = format!("code:sha256:{}", sha256(b"packed"));
    let mut packed: Json = serde_json::from_str(&flow("packed", &[("a", &[])], None)).unwrap();
    packed["image"] = json!(image);
    put_flow(&addresses, packed.to_string()).await;
    put_flow(&addresses, flow("plain", &[("a", &[])], None)).await;
    let mut old = FakeAgent::attach(&addresses, "old", 3).await;
    let waits = trigger(&addresses, "packed", "k").await.run;
    let goes = trigger(&addresses, "plain", "k").await.run;
    let assigned = async |agent: &mut FakeAgent| match agent.next(Duration::from_secs(10)).await.unwrap().message {
        Some(to_agent::Message::Assign(assign)) => (assign.token.unwrap().run, assign.work.unwrap().image),
        other => panic!("{other:?}"),
    };
    assert_eq!(assigned(&mut old).await.0, goes, "the older run is not what it can do");

    let missing = console::FeatureMissing { pool: "p".into(), feature: "code".into(), connected: 1 };
    let why = Some(console::Remark { why: Some(Why::FeatureMissing(missing)) });
    for console in cluster.consoles() {
        let told = |overview: &console::Overview| {
            overview.runs.iter().any(|row| row.run == waits && row.remark == why && row.rank == Rank::Ready as u32)
        };
        overview(&mut browser(&console, false), "which feature is missing", told).await;
    }

    let features = vec!["code".to_owned(), "teleport".to_owned()];
    let (agent, pool) = ("new".to_owned(), "p".to_owned());
    let up = proto::Up { agent, pool, capacity: 1, protocol: 2, features: features.clone(), ..Default::default() };
    let mut new = FakeAgent::attach_as(&addresses, up).await;
    assert_eq!(assigned(&mut new).await, (waits, image));
    let (leader, _) = cluster.lease().await.unwrap();
    let told = client(&addresses[leader]).get_agents(GetAgentsRequest {}).await.unwrap().into_inner().agents;
    let told: Vec<_> = told.iter().map(|agent| (&*agent.name, agent.protocol, &agent.features)).collect();
    assert_eq!(told, [("new", 2, &features), ("old", 0, &vec![])]);
    std::fs::remove_dir_all(&cluster.directory).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}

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
    let expected = AgentInfo {
        name: "fake".into(),
        pool: "p".into(),
        capacity: 3,
        connected: true,
        since_ms,
        ..Default::default()
    };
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

/// The journal's own database, which history may share, of a cluster that `name` will be given to. Said before the
/// cluster is there, since its servers are started with it.
fn journals_own(name: &str) -> Option<String> {
    let admin = std::env::var("TEST_DATABASE_URL").ok()?;
    Some(format!("{}/ostro_test_server_{name}_{}", admin.rsplit_once('/').unwrap().0, std::process::id()))
}

fn ran(_: &proto::Token) -> Duration {
    Duration::from_millis(50)
}

/// The run is over and no server has it any more; its page and its place in the list come from history.
#[tokio::test(flavor = "multi_thread")]
async fn history_answers_for_a_run_no_server_remembers() {
    let app = app("remembered");
    let url = journals_own("remembered").unwrap_or_default();
    let env = [("OSTRO_CONSOLE_DIR", app.to_str().unwrap()), ("OSTRO_HISTORY_URL", &url), ("OSTRO_SNAPSHOT_SECS", "1")];
    let Some(mut cluster) = Cluster::start("remembered", &env).await else { return };
    assert_eq!(cluster.url, url);
    let addresses = cluster.addresses();
    let agent = TestAgent::start("agent", 2, addresses.clone(), ran, cluster.db.clone());
    put_flow(&addresses, flow("f", &[("a", &[]), ("b", &["a"])], None)).await;
    let run: RunId = trigger(&addresses, "f", "k").await.run;

    let deadline = Instant::now() + Duration::from_secs(60);
    let end = loop {
        let journal = cluster.journal().await;
        let end = journal.iter().find(|(_, fact)| matches!(fact, Fact::RunFinished { .. }));
        if let Some(&(seq, _)) = end {
            break seq;
        }
        assert!(Instant::now() < deadline, "the run never ended: {journal:?}");
        sleep(Duration::from_millis(20)).await;
    };
    drop(agent);
    // A later snapshot holds nothing of the run: a node that starts from it has never seen it.
    while cluster.count("select coalesce(max(seq), 0) from snapshot").await < end
        || history_seq(&cluster.db).await < end
    {
        assert!(Instant::now() < deadline, "no snapshot or no history past {end}");
        sleep(Duration::from_millis(20)).await;
    }
    for server in &mut cluster.servers {
        server.kill();
    }
    for number in 0..3 {
        cluster.servers[number] = cluster.server(number);
    }

    for (console, address) in cluster.consoles().iter().zip(&addresses) {
        let mut browser = browser(console, false);
        overview(&mut browser, "past the end", |overview| head(overview).seq >= end).await;
        let refused = browser.get_run(GetRunRequest { run, ..Default::default() }).await.unwrap_err();
        assert_eq!(refused.code(), Code::NotFound, "{refused}");

        let past = browser.get_past_run(GetPastRunRequest { run }).await.unwrap().into_inner();
        let history = past.history.unwrap();
        assert!(history.seq >= end && history.time_ms > 0 && history.now_ms > 0, "{history:?}");
        assert_eq!((&history.node, &history.gaps[..]), (address, &[][..]));
        let page = past.page.unwrap();
        let tasks: Vec<_> = page.tasks.iter().map(|task| (task.id.as_str(), task.state())).collect();
        let done = console::TaskState::Succeeded;
        assert_eq!(tasks, [("a", done), ("b", done)]);
        assert!(page.head.is_none() && page.tasks_kept && past.attempts_left_out == 0);
        assert_eq!(page.specs.iter().map(|spec| spec.code_hash.as_str()).collect::<Vec<_>>(), ["h", "h"]);
        let row = page.run.unwrap();
        assert_eq!((row.run, row.key.as_str(), row.state()), (run, "k", RunState::Succeeded));

        let data = async |browser: &mut Browser, task: &str| {
            browser.get_task_data(GetTaskDataRequest { run, task: task.into() }).await.map(tonic::Response::into_inner)
        };
        let returned = data(&mut browser, "b").await.unwrap();
        assert!(returned.outputs_recorded && returned.from_history, "{returned:?}");
        assert_eq!(data(&mut browser, "c").await.unwrap_err().code(), Code::NotFound);

        let listed = browser.list_ended_runs(ListEndedRunsRequest::default()).await.unwrap().into_inner();
        assert!(listed.history.unwrap().seq >= end);
        let rows: Vec<_> = listed.runs.iter().map(|row| (row.run, row.state(), row.spans.len())).collect();
        assert_eq!((rows, listed.more), (vec![(run, RunState::Succeeded, 0)], false));

        let refused = browser.get_past_run(GetPastRunRequest { run: 1 << 60 }).await.unwrap_err();
        assert_eq!(said(&refused), (Code::NotFound, "history has no such run that ended"));
    }
    std::fs::remove_dir_all(&cluster.directory).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}

/// What the four calls that read history answer, with the time each of them took.
async fn past_calls(browser: &mut Browser) -> [(Status, Duration); 4] {
    let start = Instant::now();
    let listed = browser.list_ended_runs(ListEndedRunsRequest::default()).await.unwrap_err();
    let (listed, start) = ((listed, start.elapsed()), Instant::now());
    let shown = browser.get_past_run(GetPastRunRequest { run: 1 }).await.unwrap_err();
    let (shown, start) = ((shown, start.elapsed()), Instant::now());
    let latest = browser.get_recent_runs(GetRecentRunsRequest::default()).await.unwrap_err();
    let (latest, start) = ((latest, start.elapsed()), Instant::now());
    let data = browser.get_task_data(GetTaskDataRequest { run: 1, task: "a".into() }).await.unwrap_err();
    [listed, shown, latest, (data, start.elapsed())]
}

#[tokio::test(flavor = "multi_thread")]
async fn without_history_the_calls_say_which_it_is() {
    let app = app("unkept");
    let nobody = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let url = format!("postgres://postgres@{nobody}/history");
    let cases = [
        ("unkept", None, (Code::FailedPrecondition, "this server keeps no history")),
        ("unreached", Some(url.as_str()), (Code::Unavailable, "history did not answer")),
    ];
    for (name, url, expected) in cases {
        let mut env = vec![("OSTRO_CONSOLE_DIR", app.to_str().unwrap())];
        env.extend(url.map(|url| ("OSTRO_HISTORY_URL", url)));
        let Some(cluster) = Cluster::start(name, &env).await else { return };
        put_flow(&cluster.addresses(), flow("f", &[("a", &[])], None)).await;
        for console in cluster.consoles() {
            let mut browser = browser(&console, false);
            overview(&mut browser, "with the flow", |overview| !overview.flows.is_empty()).await;
            for (refused, took) in past_calls(&mut browser).await {
                assert_eq!(said(&refused), expected);
                assert!(took < Duration::from_secs(4), "{took:?}");
            }
            // As ever.
            browser.get_overview(GetOverviewRequest {}).await.unwrap();
        }
        std::fs::remove_dir_all(&cluster.directory).unwrap();
    }
    std::fs::remove_dir_all(&app).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_page_of_ended_runs_goes_on_after_its_last_row() {
    let app = app("pages");
    let Some(history) = HistoryDatabase::make("pages").await else { return };
    let env = [("OSTRO_CONSOLE_DIR", app.to_str().unwrap()), ("OSTRO_HISTORY_URL", history.url.as_str())];
    let Some(cluster) = Cluster::start("pages", &env).await else { return };
    let addresses = cluster.addresses();
    let mut ir: serde_json::Value = serde_json::from_str(&flow("f", &[("a", &[])], None)).unwrap();
    ir["max_active_runs"] = 1.into();
    put_flow(&addresses, ir.to_string()).await;
    // With no agent the first run stays, and all that follow wait behind it until they are cancelled.
    trigger(&addresses, "f", "first").await;
    let mut browser = browser(&cluster.consoles()[0], false);
    let mut cancelled = Vec::new();
    for number in 0..51 {
        let run = trigger(&addresses, "f", &format!("q{number}")).await.run;
        browser.cancel(CancelRequest { run }).await.unwrap();
        cancelled.push(run);
    }
    history.reaches(cluster.last_seq().await).await;

    let mut ask = async |request: ListEndedRunsRequest| {
        let answer = browser.list_ended_runs(request).await.unwrap().into_inner();
        let runs: Vec<_> = answer.runs.iter().map(|row| (row.ended_ms.unwrap(), row.run)).collect();
        (runs, answer.more)
    };
    let (first, more) = ask(ListEndedRunsRequest::default()).await;
    assert_eq!((first.len(), more), (50, true));
    let (before_ms, before_run) = *first.last().unwrap();
    let request = ListEndedRunsRequest { before_ms: Some(before_ms), before_run, ..Default::default() };
    let (rest, more) = ask(request).await;
    assert_eq!((rest.len(), more), (1, false));
    let listed: Vec<_> = first.into_iter().chain(rest).collect();
    assert!(listed.is_sorted_by(|later, earlier| later > earlier), "the latest end first: {listed:?}");
    let mut runs: Vec<_> = listed.into_iter().map(|(_, run)| run).collect();
    runs.sort_unstable();
    assert_eq!(runs, cancelled);

    // What is asked for narrows the list: `q5` and `q50`, and no run of another end or flow.
    let asked = |flow: &str, state: RunState, key_start: &str| ListEndedRunsRequest {
        flow: flow.into(),
        states: vec![state.into()],
        key_start: key_start.into(),
        ..Default::default()
    };
    assert_eq!(ask(asked("f", RunState::Cancelled, "q5")).await.0.len(), 2);
    assert_eq!(ask(asked("f", RunState::Succeeded, "q5")).await.0, []);
    assert_eq!(ask(asked("g", RunState::Cancelled, "q5")).await.0, []);
    std::fs::remove_dir_all(&cluster.directory).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn recent_runs_are_those_of_the_flow() {
    let app = app("recent");
    let Some(history) = HistoryDatabase::make("recent").await else { return };
    let env = [("OSTRO_CONSOLE_DIR", app.to_str().unwrap()), ("OSTRO_HISTORY_URL", history.url.as_str())];
    let Some(cluster) = Cluster::start("recent", &env).await else { return };
    let addresses = cluster.addresses();
    for id in ["f", "g"] {
        put_flow(&addresses, flow(id, &[("a", &[])], None)).await;
    }
    let mut browser = browser(&cluster.consoles()[0], false);
    // One of `f` is cancelled while no agent is there; then an agent fails every task it is given.
    let run = trigger(&addresses, "f", "cancelled").await.run;
    browser.cancel(CancelRequest { run }).await.unwrap();
    let _agent = TestAgent::start_failing("agent", 2, addresses.clone(), ran, |_| true, cluster.db.clone());
    for (flow, key) in [("f", "first"), ("f", "second"), ("g", "other")] {
        trigger(&addresses, flow, key).await;
    }
    let deadline = Instant::now() + Duration::from_secs(60);
    let finished = |(_, fact): &&(i64, Fact)| matches!(fact, Fact::RunFinished { .. });
    while cluster.journal().await.iter().filter(finished).count() < 4 {
        assert!(Instant::now() < deadline, "the runs never ended");
        sleep(Duration::from_millis(20)).await;
    }
    history.reaches(cluster.last_seq().await).await;

    for (flow, failed, mut keys) in [
        ("f", 2, vec!["cancelled", "first", "second"]),
        ("g", 1, vec!["other"]),
        ("", 3, vec!["cancelled", "first", "other", "second"]),
        ("nobody", 0, vec![]),
    ] {
        let request = ListEndedRunsRequest { flow: flow.into(), ..Default::default() };
        let listed = browser.list_ended_runs(request).await.unwrap().into_inner().runs;
        // All there are, as many as fit, and none of them for the count alone.
        for most in [50, 2, 0] {
            let request = GetRecentRunsRequest { flow: flow.into(), most };
            let recent = browser.get_recent_runs(request).await.unwrap().into_inner();
            let rows = &listed[..listed.len().min(most as usize)];
            assert_eq!((&recent.runs[..], recent.failed), (rows, failed), "{flow:?}, {most} at most");
            let head = recent.history.unwrap();
            assert_eq!(recent.failed_since_ms, head.now_ms - 24 * 60 * 60 * 1000);
            assert!(head.seq > 0 && head.node == addresses[0], "{head:?}");
        }
        let mut found: Vec<_> = listed.iter().map(|row| row.key.as_str()).collect();
        found.sort_unstable();
        keys.sort_unstable();
        assert_eq!(found, keys, "{flow:?}");
        assert!(listed.iter().all(|row| row.spans.is_empty()));
    }

    for (flow, most) in [("", 51), ("", u32::MAX), ("a\0", 1)] {
        let request = GetRecentRunsRequest { flow: flow.into(), most };
        let refused = browser.get_recent_runs(request).await.unwrap_err();
        assert_eq!(refused.code(), Code::InvalidArgument, "{flow:?}, {most}: {refused}");
    }
    std::fs::remove_dir_all(&cluster.directory).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_state_that_is_not_an_end_is_refused() {
    let app = app("asked");
    // Refused before anything is read, so no database of history is needed.
    let env = [("OSTRO_CONSOLE_DIR", app.to_str().unwrap()), ("OSTRO_HISTORY_URL", "postgres://127.0.0.1:1/none")];
    let Some(cluster) = Cluster::start("asked", &env).await else { return };
    let mut browser = browser(&cluster.consoles()[0], false);
    overview(&mut browser, "listening", |_| true).await;
    let not_ends = [RunState::Unspecified, RunState::Queued, RunState::Running, RunState::Cancelling];
    let mut requests: Vec<_> = not_ends
        .map(|state| ListEndedRunsRequest {
            states: vec![RunState::Succeeded.into(), state.into()],
            ..Default::default()
        })
        .into();
    requests.push(ListEndedRunsRequest { states: vec![99], ..Default::default() });
    requests.push(ListEndedRunsRequest { flow: "a\0".into(), ..Default::default() });
    requests.push(ListEndedRunsRequest { key_start: "k".repeat(251), ..Default::default() });
    for request in requests {
        let refused = browser.list_ended_runs(request.clone()).await.unwrap_err();
        assert_eq!(refused.code(), Code::InvalidArgument, "{request:?}: {refused}");
    }
    std::fs::remove_dir_all(&cluster.directory).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}

/// A description as `compile` writes it, of one task per entry: its id, and the text of its function, or `None` for a
/// container task. Beside it, the source files of `written`, each under the hash of the text it stands for.
fn describe(directory: &Path, id: &str, tasks: &[(&str, Option<&str>)], written: &[(&str, &str)]) -> PathBuf {
    let ids: Vec<(&str, &[&str])> = tasks.iter().map(|&(id, _)| (id, &[][..])).collect();
    let mut ir: Json = serde_json::from_str(&flow(id, &ids, None)).unwrap();
    for (task, (_, text)) in ir["tasks"].as_array_mut().unwrap().iter_mut().zip(tasks) {
        match text {
            Some(text) => task["code_hash"] = json!(sha256(text.as_bytes())),
            None => task["kind"] = json!("container"),
        }
    }
    let directory = directory.join(id);
    std::fs::create_dir_all(directory.join("source")).unwrap();
    for (of, text) in written {
        std::fs::write(directory.join(format!("source/{}.py", sha256(of.as_bytes()))), text).unwrap();
    }
    let file = directory.join(format!("{id}.json"));
    std::fs::write(&file, ir.to_string()).unwrap();
    file
}

/// How many versions the store keeps of the object at `source/{hash}`.
fn versions(store: &(String, String, String), bucket: &str, hash: &str) -> usize {
    let url = format!("{}/{bucket}?prefix=source%2F{hash}&versions=", store.0);
    let (status, body) = testing::signed(store, &[&url]);
    let body = String::from_utf8(body).unwrap();
    assert!(status == 200 && body.contains("ListVersionsResult"), "{status}: {body}");
    body.matches("<Version>").count()
}

/// Publishing uploads each function's text once before it registers, and the console gives it by the hash that a
/// task's spec carries.
#[tokio::test(flavor = "multi_thread")]
async fn put_flow_publishes_the_source_beside_the_description() {
    let Some(store) = store() else { return };
    let app = app("source");
    let (bucket, storage) = bucket(&store, "console-source");
    let mut env = vec![("OSTRO_CONSOLE_DIR", app.to_str().unwrap())];
    env.extend(storage.iter().map(|(name, value)| (*name, value.as_str())));
    let Some(cluster) = Cluster::start("source", &env).await else { return };
    set_limit(&cluster.addresses(), "waits for a leader", 1).await;
    let directory = cluster.directory.join("ir");
    let publish = |file: &Path, storage: &[(&str, String)]| {
        let output = put_flow_command(&cluster, file, storage);
        (output.status.success(), String::from_utf8(output.stderr).unwrap())
    };
    let mut reader = browser(&cluster.consoles()[0], false);
    let mut source = async |code_hash: String| {
        reader.get_source(GetSourceRequest { code_hash }).await.map(|answer| answer.into_inner().text)
    };

    // Two tasks of one function, a task whose file is missing, one over 1 MiB, and a container task.
    let (shared, gone) = ("def shared() -> None:\n    print('\u{e9}')\n", "def gone() -> None:\n    pass\n");
    let big = format!("def big() -> None:\n    \"{}\"\n", "x".repeat(1 << 20));
    let tasks = [("a", Some(shared)), ("b", Some(shared)), ("gone", Some(gone)), ("big", Some(&*big)), ("c", None)];
    let file = describe(&directory, "f", &tasks, &[(shared, shared), (&big, &big)]);
    let (published, said_then) = publish(&file, &storage);
    assert!(published, "{said_then}");
    let lines: Vec<_> = said_then.lines().collect();
    assert!(
        matches!(lines[..], [first, second]
        if first.starts_with("task `gone`: no file ") && first.ends_with(", so its source is not published")
            && second == "task `big`: the text of its function is more than 1048576 bytes, so its source is not \
                          published"),
        "{said_then}"
    );
    let hashes = [shared, gone, &big].map(|text| sha256(text.as_bytes()));
    assert_eq!(hashes.each_ref().map(|hash| versions(&store, &bucket, hash)), [1, 0, 0]);
    assert_eq!(source(hashes[0].clone()).await.unwrap(), shared);
    assert_eq!(source(hashes[1].clone()).await.unwrap_err().code(), Code::NotFound);
    assert_eq!(source(hashes[2].clone()).await.unwrap_err().code(), Code::NotFound);
    // More calls at once than there are places for reads of the store: each waits for one.
    let [mut a, mut b, mut c] = [(); 3].map(|()| browser(&cluster.consoles()[0], false));
    let of = || GetSourceRequest { code_hash: hashes[0].clone() };
    let at_once = tokio::join!(a.get_source(of()), b.get_source(of()), c.get_source(of()));
    for answer in [at_once.0, at_once.1, at_once.2] {
        assert_eq!(answer.unwrap().into_inner().text, shared);
    }

    // A second time puts nothing.
    let (published, said_then) = publish(&file, &storage);
    assert!(published, "{said_then}");
    assert_eq!(versions(&store, &bucket, &hashes[0]), 1);

    // A file that is not what was compiled: refused before the flow is registered.
    let (old, new) = ("def old() -> None:\n    pass\n", "def new() -> None:\n    pass\n");
    let changed = describe(&directory, "changed", &[("a", Some(old))], &[(old, new)]);
    let (published, said_then) = publish(&changed, &storage);
    assert!(
        !published && said_then.contains("task `a`") && said_then.contains("is not what was compiled"),
        "{said_then}"
    );
    let hashes_of_changed = [old, new].map(|text| sha256(text.as_bytes()));
    assert_eq!(hashes_of_changed.map(|hash| versions(&store, &bucket, &hash)), [0, 0]);

    // A store that does not answer: the flow is not registered either.
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let mut away = storage.clone();
    away[0].1 = format!("http://{closed}");
    let unstored = describe(&directory, "unstored", &[("a", Some(old))], &[(old, old)]);
    let (published, said_then) = publish(&unstored, &away);
    assert!(!published && said_then.contains("the store did not answer"), "{said_then}");
    assert!(!said_then.contains(&store.2), "{said_then}");

    // A store that refuses, as with a wrong secret: not registered either.
    let mut wrong = storage.clone();
    wrong[4].1 = "not-the-secret".to_owned();
    let (published, said_then) = publish(&unstored, &wrong);
    assert!(
        !published && said_then.contains("source of task `a`") && said_then.contains("it answered 403"),
        "{said_then}"
    );

    // What is not a file is not read: it could go on for ever, or never begin.
    let endless = describe(&directory, "endless", &[("a", Some(old))], &[]);
    let path = directory.join(format!("endless/source/{}.py", sha256(old.as_bytes())));
    std::os::unix::fs::symlink("/dev/null", path).unwrap();
    let (published, said_then) = publish(&endless, &storage);
    assert!(!published && said_then.contains("task `a`") && said_then.contains("is not a file"), "{said_then}");

    // A code_hash that is no SHA-256 names no file: it is said, and the next task goes on, here with a file of exactly
    // the most that is stored.
    let most = "x".repeat(1 << 20);
    let tasks = [("a", Some(old)), ("b", Some(&*most))];
    let strange = describe(&directory, "strange", &tasks, &[(old, old), (&most, &most)]);
    let mut ir: Json = serde_json::from_slice(&std::fs::read(&strange).unwrap()).unwrap();
    ir["tasks"][0]["code_hash"] = json!("../f/f");
    std::fs::write(&strange, ir.to_string()).unwrap();
    let (published, said_then) = publish(&strange, &storage);
    let line = "task `a`: its code_hash is not a SHA-256, so its source is not published\n";
    assert!(published && said_then == line, "{said_then}");
    assert_eq!(versions(&store, &bucket, &sha256(most.as_bytes())), 1);

    // Without storage settings the flow is registered as ever, and it says that its source is not.
    let without = describe(&directory, "without", &[("a", Some(old))], &[(old, old)]);
    let (published, said_then) = publish(&without, &[]);
    assert!(published && said_then.starts_with("source is not published: "), "{said_then}");
    assert_eq!(versions(&store, &bucket, &sha256(old.as_bytes())), 0);

    let mut browser = browser(&cluster.consoles()[0], false);
    // A console's node may still be behind the journal.
    let shown = overview(&mut browser, "with the flows", |overview| overview.flows.len() == 3).await;
    let flows: Vec<_> = shown.flows.iter().map(|flow| flow.id.as_str()).collect();
    assert_eq!(flows, ["f", "strange", "without"]);
    let page = browser.get_flow(GetFlowRequest { flow: "f".into() }).await.unwrap().into_inner();
    let told: Vec<_> = page.tasks.iter().map(|task| task.code_hash.as_str()).collect();
    assert_eq!(told, [&hashes[0], &hashes[0], &hashes[1], &hashes[2], ""]);
    let run = trigger(&cluster.addresses(), "f", "k").await.run;
    let seq = cluster.last_seq().await;
    overview(&mut browser, "past the trigger", |overview| head(overview).seq >= seq).await;
    let page = browser.get_run(GetRunRequest { run, specs_of: String::new() }).await.unwrap().into_inner();
    assert_eq!(page.specs.iter().map(|spec| spec.code_hash.as_str()).collect::<Vec<_>>(), told);

    std::fs::remove_dir_all(&cluster.directory).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}

/// A description of a flow whose packed code is `code`, as its image says; beside it, the file of that digest with
/// `written` in it. Then the file's path and its digest.
fn describe_code(directory: &Path, id: &str, code: &[u8], written: Option<&[u8]>) -> (PathBuf, PathBuf, String) {
    let digest = sha256(code);
    let mut ir: Json = serde_json::from_str(&flow(id, &[("a", &[])], None)).unwrap();
    ir["image"] = json!(format!("code:sha256:{digest}"));
    let directory = directory.join(id);
    std::fs::create_dir_all(directory.join("code")).unwrap();
    let packed = directory.join(format!("code/{digest}.zip"));
    if let Some(written) = written {
        std::fs::write(&packed, written).unwrap();
    }
    let file = directory.join(format!("{id}.json"));
    std::fs::write(&file, ir.to_string()).unwrap();
    (file, packed, digest)
}

/// The flows the journal has a version of, in the order they were registered in.
async fn registered(cluster: &Cluster) -> Vec<String> {
    let facts = cluster.journal().await.into_iter();
    let flows = facts.filter_map(|(_, fact)| match fact {
        Fact::FlowRegistered { flow, .. } => Some(flow.ir().id.clone()),
        _ => None,
    });
    flows.collect()
}

fn publish(cluster: &Cluster, file: &Path, settings: &[(&str, String)]) -> (bool, String) {
    let output = put_flow_command(cluster, file, settings);
    (output.status.success(), String::from_utf8(output.stderr).unwrap())
}

/// The control plane takes the bytes as they are: nothing here is a zip.
#[tokio::test(flavor = "multi_thread")]
async fn code_is_stored_before_its_flow_is_registered() {
    let Some(store) = store() else { return };
    let Some(cluster) = Cluster::start("code", &[]).await else { return };
    set_limit(&cluster.addresses(), "waits for a leader", 1).await;
    let (bucket, storage) = bucket(&store, "code");
    let directory = cluster.directory.join("ir");
    let code = b"not a zip";
    let (file, _, digest) = describe_code(&directory, "f", code, Some(code));
    let key = code_key(&digest);
    let stored = || testing::versions(&store, &bucket, "code/");

    // Where no server answers, the code is there and the flow is not.
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let mut nobody = storage.clone();
    nobody.push(("OSTRO_SERVERS", format!("http://{closed}")));
    let (published, said_then) = publish(&cluster, &file, &nobody);
    assert!(!published, "{said_then}");
    assert_eq!((stored(), registered(&cluster).await), (vec![key.clone()], vec![]));

    // Code that is there is not put again, whether its flow is new or not.
    for _ in 0..2 {
        let (published, said_then) = publish(&cluster, &file, &storage);
        assert!(published, "{said_then}");
        assert_eq!((stored(), registered(&cluster).await), (vec![key.clone()], vec!["f".to_owned()]));
    }

    // A damaged object is put again: one as long as the code, a part of it, and one that is longer.
    for (times, damaged) in (1..).zip([&b"not a zap"[..], b"not a", b"not a zip, and more"]) {
        testing::real(&store, &bucket).put(&key, damaged.to_vec(), std::time::SystemTime::now()).await.unwrap();
        let (published, said_then) = publish(&cluster, &file, &storage);
        assert!(published, "{said_then}");
        assert_eq!((testing::object(&store, &bucket, &key), stored().len()), (code.to_vec(), 1 + 2 * times));
    }

    // The most that is taken, in a bucket that can be removed with it.
    let most = vec![b'x'; MOST_CODE_BYTES];
    let (file, _, digest) = describe_code(&directory, "most", &most, Some(&most));
    let large = testing::bucket(&store, "code-most", false);
    let mut elsewhere = storage.clone();
    elsewhere[1].1.clone_from(&large);
    let (published, said_then) = publish(&cluster, &file, &elsewhere);
    assert!(published, "{said_then}");
    assert!(testing::object(&store, &large, &code_key(&digest)) == most);
    for path in [format!("{large}/{}", code_key(&digest)), large] {
        let (status, _) = testing::signed(&store, &["-X", "DELETE", &format!("{}/{path}", store.0)]);
        assert_eq!(status, 204, "{path} stays");
    }

    // A flow of another image needs no code.
    let before = stored().len();
    let (published, said_then) = publish(&cluster, &describe(&directory, "plain", &[], &[]), &storage);
    assert!(published && said_then.is_empty(), "{said_then}");
    assert_eq!(
        (stored().len(), registered(&cluster).await),
        (before, ["f", "most", "plain"].map(str::to_owned).into())
    );

    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_flow_whose_code_cannot_be_stored_is_not_registered() {
    let Some(store) = store() else { return };
    let Some(cluster) = Cluster::start("uncoded", &[]).await else { return };
    set_limit(&cluster.addresses(), "waits for a leader", 1).await;
    let (bucket, storage) = bucket(&store, "uncoded");
    let directory = cluster.directory.join("ir");
    let code = b"packed";
    let refused = |file: &Path, settings: &[(&str, String)], why: &str| {
        let (published, said_then) = publish(&cluster, file, settings);
        assert!(!published && said_then.contains("cannot publish the code") && said_then.contains(why), "{said_then}");
        assert!(!said_then.contains(&store.2), "{said_then}");
    };

    let (good, _, digest) = describe_code(&directory, "f", code, Some(code));
    refused(&good, &[], "the storage settings (OSTRO_S3_*) are not set");

    let (missing, path, _) = describe_code(&directory, "missing", code, None);
    refused(&missing, &storage, &format!("no file {}", path.display()));

    let (changed, path, _) = describe_code(&directory, "changed", code, Some(b"Packed"));
    refused(&changed, &storage, &format!("{} is not what was compiled", path.display()));

    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let mut away = storage.clone();
    away[0].1 = format!("http://{closed}");
    refused(&good, &away, "the store did not answer");
    let mut wrong = storage.clone();
    wrong[4].1 = "not-the-secret".to_owned();
    refused(&good, &wrong, "it answered 403");
    // Nothing is there to read, and nothing can be written: here it is the write that fails. It says how much it sent,
    // as a slow line is what keeps large code from the store.
    let mut nowhere = storage.clone();
    nowhere[1].1 = "ostro-no-such-bucket".to_owned();
    refused(&good, &nowhere, "it answered 404");
    refused(&good, &nowhere, "cannot store its 6 bytes");

    let large = vec![b'x'; MOST_CODE_BYTES + 1];
    let (large, path, _) = describe_code(&directory, "large", &large, Some(&large));
    refused(&large, &storage, &format!("{} is more than 8388608 bytes", path.display()));

    // It could go on for ever, or never begin.
    let (endless, path, _) = describe_code(&directory, "endless", code, None);
    std::os::unix::fs::symlink("/dev/zero", &path).unwrap();
    refused(&endless, &storage, &format!("{} is not a file", path.display()));

    // An image that says code and names no digest: no path is made of it, and a server is not needed to refuse it.
    let mut ir: Json = serde_json::from_slice(&std::fs::read(&good).unwrap()).unwrap();
    ir["image"] = json!(format!("code:sha256:../{}", &digest[3..]));
    let strange = directory.join("strange.json");
    std::fs::write(&strange, ir.to_string()).unwrap();
    refused(&strange, &storage, "64 lower-case hex digits");

    assert_eq!(testing::versions(&store, &bucket, ""), Vec::<String>::new());
    assert_eq!(registered(&cluster).await, Vec::<String>::new());
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

/// Reads of a store that does not answer wait in places of their own: no page waits for them.
#[tokio::test(flavor = "multi_thread")]
async fn a_silent_store_keeps_no_page_waiting() {
    let app = app("mute");
    // It takes connections and says nothing.
    let mute = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", mute.local_addr().unwrap());
    let values = [endpoint.as_str(), "ostro-bucket", "us-east-1", "a-key", "a-secret"];
    let mut env: Vec<(&str, &str)> = ostro_blob::VARIABLES.into_iter().zip(values).collect();
    env.push(("OSTRO_CONSOLE_DIR", app.to_str().unwrap()));
    let Some(cluster) = Cluster::start("mute", &env).await else { return };
    let mut reader = browser(&cluster.consoles()[0], false);
    overview(&mut reader, "at all", |_| true).await;
    let ask = || {
        let mut browser = browser(&cluster.consoles()[0], false);
        tokio::spawn(async move {
            let start = Instant::now();
            let refused = browser.get_source(GetSourceRequest { code_hash: sha256(b"x") }).await.unwrap_err();
            (start.elapsed(), refused)
        })
    };

    // Two reads are with the store, as its two connections show.
    let held = [ask(), ask()];
    let _connections = [mute.accept().await.unwrap(), mute.accept().await.unwrap()];
    let start = Instant::now();
    reader.get_overview(GetOverviewRequest {}).await.unwrap();
    assert!(start.elapsed() < Duration::from_secs(1), "a page took {:?}", start.elapsed());

    // A third has its 3 s for the wait and the read together, not for each.
    let (took, refused) = ask().await.unwrap();
    assert_eq!(refused.code(), Code::Unavailable);
    assert!(took < Duration::from_millis(4500), "{took:?}");
    for call in held {
        let (_, refused) = call.await.unwrap();
        assert_eq!(said(&refused), (Code::Unavailable, "the store did not answer"));
    }

    std::fs::remove_dir_all(&cluster.directory).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}
