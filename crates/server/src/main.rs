//! Gateway and core in one binary, and a small command line for both.

mod gateway;
mod hub;
mod leader;
mod wire;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use ostro_core::graph::Dag;
use ostro_proto::control_client::ControlClient;
use ostro_proto::control_server::ControlServer;
use ostro_proto::{self as proto, MAX_MESSAGE_BYTES};
use ostro_store::Store;
use tokio::signal::unix::{SignalKind, signal};
use tonic::transport::{Channel, Server};

/// How long requests in flight may take after a signal to stop.
const GRACE: Duration = Duration::from_secs(5);

const USAGE: &str = "usage:
  ostro-server serve                          needs OSTRO_DATABASE_URL; OSTRO_LISTEN (127.0.0.1:7400), OSTRO_SHARD (0)
                                              other addresses need OSTRO_NO_AUTH=yes: nobody is asked who they are
  ostro-server check-dag GRAPH_JSON_FILE ...   needs no server
  ostro-server put-dag GRAPH_JSON_FILE VERSION
  ostro-server set-pool NAME SLOTS
  ostro-server trigger DAG_ID RUN_KEY [CONF_JSON [LOGICAL_DATE]]
  ostro-server pause DAG_ID | unpause DAG_ID
  ostro-server status DAG_ID RUN_KEY
  ostro-server worker-gone WORKER
The others talk to the nodes in OSTRO_SERVERS (http://127.0.0.1:7400), separated by commas.";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr).init();
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    match arguments.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["serve"] => serve().await,
        ["check-dag", files @ ..] => files.iter().try_for_each(|file| check(file).with_context(|| (*file).to_owned())),
        [command, rest @ ..] => control(command, rest).await,
        [] => bail!(USAGE),
    }
}

/// What the server checks when a DAG is published.
fn check(file: &str) -> anyhow::Result<()> {
    Dag::new(serde_json::from_str(&std::fs::read_to_string(file)?)?, "unpublished".into())?;
    Ok(())
}

async fn serve() -> anyhow::Result<()> {
    let url = std::env::var("OSTRO_DATABASE_URL").context("OSTRO_DATABASE_URL is not set")?;
    let listen: SocketAddr = setting("OSTRO_LISTEN", "127.0.0.1:7400").parse().context("OSTRO_LISTEN")?;
    if !listen.ip().is_loopback() && setting("OSTRO_NO_AUTH", "") != "yes" {
        bail!("there is no authentication yet, so {listen} needs OSTRO_NO_AUTH=yes");
    }
    let shard: i16 = setting("OSTRO_SHARD", "0").parse().context("OSTRO_SHARD")?;
    // Reads from anyone must not keep the core from committing or renewing its lease: each has connections of its own.
    // The core needs one for the batch in flight, one for the renewal, one for upkeep and one for a trigger's read.
    let store = Store::connect(&url, shard, 8).await?;
    let journal = Store::connect(&url, shard, 4).await?;
    store.create().await?; // an existing schema is brought up to date by the active core
    let hub = Arc::new(hub::Hub::default());
    let started = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_nanos();
    let holder = format!("{listen}/{}/{started}", std::process::id());
    let mut leader = tokio::spawn(leader::run(journal, holder, hub.clone()));
    let gateway = gateway::Gateway { store, hub: hub.clone() };
    let service = ControlServer::new(gateway).max_decoding_message_size(MAX_MESSAGE_BYTES);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    // Keepalives find out about agents that vanished without closing their connection.
    let server = Server::builder()
        .http2_keepalive_interval(Some(Duration::from_secs(10)))
        .http2_keepalive_timeout(Some(Duration::from_secs(10)))
        .add_service(service)
        .serve_with_shutdown(listen, async { drop(stopped.await) });
    tokio::pin!(server);
    let mut terminate = signal(SignalKind::terminate())?;
    tokio::select! {
        result = &mut server => return Ok(result?),
        result = tokio::signal::ctrl_c() => result?,
        _ = terminate.recv() => {}
        // A node that no longer competes for the lease would serve as a standby for ever: let the supervisor restart it.
        ended = &mut leader => bail!("the core's task ended: {ended:?}"),
    }
    // Ends the agents' streams, which never end by themselves, and refuses new commands. Requests that the core has
    // already taken are answered once their batch is committed.
    hub.set_leader(None);
    let _ = stop.send(()); // the server may have ended by itself
    if tokio::time::timeout(GRACE, server).await.is_err() {
        tracing::warn!("requests were still open after {GRACE:?}");
    }
    Ok(())
}

fn setting(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.into())
}

/// Tries every node, because only the active one accepts changes.
async fn control(command: &str, arguments: &[&str]) -> anyhow::Result<()> {
    let servers = setting("OSTRO_SERVERS", "http://127.0.0.1:7400");
    let mut last = None;
    for server in servers.split(',') {
        let client = match ControlClient::connect(server.to_owned()).await {
            Ok(client) => client,
            Err(error) => {
                last = Some(anyhow::Error::from(error).context(server.to_owned()));
                continue;
            }
        };
        match ask(client, command, arguments).await {
            Err(error)
                if error.downcast_ref::<tonic::Status>().is_some_and(|s| s.code() == tonic::Code::Unavailable) =>
            {
                last = Some(error);
            }
            result => return result,
        }
    }
    Err(last.unwrap_or_else(|| anyhow::anyhow!("OSTRO_SERVERS is empty")))
}

#[expect(clippy::print_stdout, reason = "this is a command line")]
async fn ask(mut client: ControlClient<Channel>, command: &str, arguments: &[&str]) -> anyhow::Result<()> {
    match (command, arguments) {
        ("put-dag", [file, version]) => {
            let graph_json = std::fs::read_to_string(file).with_context(|| (*file).to_owned())?;
            client.put_dag(proto::PutDagRequest { graph_json, version: (*version).into() }).await?;
        }
        ("set-pool", [name, slots]) => {
            client.set_pool(proto::SetPoolRequest { name: (*name).into(), slots: slots.parse()? }).await?;
        }
        ("trigger", [dag_id, run_key, rest @ ..]) if rest.len() < 3 => {
            let conf_json = rest.first().copied().unwrap_or_default().to_owned();
            let logical_at = rest.get(1).map(|at| at.parse::<jiff::Timestamp>()).transpose().context("LOGICAL_DATE")?;
            let request = proto::TriggerRequest {
                dag_id: (*dag_id).into(),
                run_key: (*run_key).into(),
                logical_at: logical_at.map(|at| at.as_millisecond()),
                conf_json,
            };
            let created = client.trigger(request).await?.into_inner().created;
            println!("{}", if created { "created" } else { "exists" });
        }
        ("pause" | "unpause", [dag_id]) => {
            let request = proto::PauseDagRequest { dag_id: (*dag_id).into(), paused: command == "pause" };
            client.pause_dag(request).await?;
        }
        ("status", [dag_id, run_key]) => {
            let request = proto::FindRunsRequest {
                dag_id: (*dag_id).into(),
                run_keys: vec![(*run_key).into()],
                with_tasks: true,
                ..Default::default()
            };
            let run = client.find_runs(request).await?.into_inner().runs.pop().context("no such run")?;
            println!("{}", run.state);
            for task in run.tasks {
                println!("{}\t{}\t{}\t{}", task.task_id, task.map, task.state, task.try_number);
            }
        }
        ("worker-gone", [worker]) => {
            client.worker_gone(proto::WorkerGoneRequest { worker: (*worker).into() }).await?;
        }
        _ => bail!(USAGE),
    }
    Ok(())
}
