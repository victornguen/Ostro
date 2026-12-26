//! What the console needs of the nodes, asked of real processes.
#![allow(clippy::unwrap_used, clippy::panic)]

mod cluster;

use std::path::{Path, PathBuf};

use hyper_util::client::legacy::{Client, connect::HttpConnector};
use hyper_util::rt::TokioExecutor;
use ostro_core::fact::Fact;
use ostro_core::model::RunId;
use ostro_proto::console::console_client::ConsoleClient;
use ostro_proto::console::{
    self, CancelRequest, GetFlowRequest, GetOverviewRequest, GetPastRunRequest, GetRecentRunsRequest, GetRunRequest,
    GetTaskDataRequest, ListEndedRunsRequest, RunState, TriggerRequest,
};
use ostro_proto::v2::{self as proto, AgentInfo, GetAgentsRequest};
use tokio::time::{Duration, Instant, sleep};
use tonic::body::Body;
use tonic::service::interceptor::InterceptedService;
use tonic::{Code, Request, Status};
use tonic_web::{GrpcWebCall, GrpcWebClientLayer, GrpcWebClientService};
use tower::Layer as _;

use crate::cluster::{
    Cluster, FakeAgent, HistoryDatabase, SERVER, TestAgent, client, flow, history_seq, put_flow, trigger,
};

type Web = GrpcWebClientService<Client<HttpConnector, GrpcWebCall<Body>>>;
type Origin = Box<dyn FnMut(Request<()>) -> Result<Request<()>, Status> + Send>;
type Browser = ConsoleClient<InterceptedService<Web, Origin>>;

/// What the app does in a browser that loaded it from this console.
fn browser(console: &str, http2: bool) -> Browser {
    let web = GrpcWebClientLayer::new().layer(Client::builder(TokioExecutor::new()).http2_only(http2).build_http());
    let origin: tonic::metadata::AsciiMetadataValue = console.parse().unwrap();
    let own: Origin = Box::new(move |mut request| {
        request.metadata_mut().insert("origin", origin.clone());
        Ok(request)
    });
    ConsoleClient::with_origin(InterceptedService::new(web, own), console.parse().unwrap())
}

/// A directory with a page, for `OSTRO_CONSOLE_DIR`.
fn app(name: &str) -> PathBuf {
    let app = std::env::temp_dir().join(format!("ostro_app_{name}_{}", std::process::id()));
    std::fs::create_dir_all(&app).unwrap();
    std::fs::write(app.join("index.html"), "the page").unwrap();
    app
}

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
    let cases: [(&[(&str, &str)], &str); 5] = [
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
        command.arg("serve").env("OSTRO_DATABASE_URL", "postgres://127.0.0.1:1/none").env_remove("OSTRO_NO_AUTH");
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
        let output = command.env(setting, &taken).env(other, "127.0.0.1:0").output().unwrap();
        let error = String::from_utf8_lossy(&output.stderr).into_owned();
        assert!(!output.status.success() && error.contains(&format!("Error: {setting} {taken}")), "{error}");
        assert!(error.contains("in use"), "{error}");
    }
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
    let expected = AgentInfo { name: "fake".into(), pool: "p".into(), capacity: 3, connected: true, since_ms };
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
