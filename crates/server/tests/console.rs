//! What the console needs of the nodes, asked of real processes.
#![allow(clippy::unwrap_used, clippy::panic)]

mod cluster;

use std::path::{Path, PathBuf};

use hyper_util::client::legacy::{Client, connect::HttpConnector};
use hyper_util::rt::TokioExecutor;
use ostro_proto::console::console_client::ConsoleClient;
use ostro_proto::console::{self, CancelRequest, GetFlowRequest, GetOverviewRequest, GetRunRequest, TriggerRequest};
use ostro_proto::v2::{self as proto, AgentInfo, GetAgentsRequest};
use tokio::time::{Duration, Instant, sleep};
use tonic::body::Body;
use tonic::service::interceptor::InterceptedService;
use tonic::{Code, Request, Status};
use tonic_web::{GrpcWebCall, GrpcWebClientLayer, GrpcWebClientService};
use tower::Layer as _;

use crate::cluster::{Cluster, FakeAgent, SERVER, client, flow, put_flow};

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

        browser.cancel(CancelRequest { run: created.run }).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let page = browser.get_run(GetRunRequest { run: created.run }).await.unwrap().into_inner();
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
        assert_eq!(browser.get_run(GetRunRequest { run: 1 << 60 }).await.unwrap_err().code(), Code::NotFound);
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
