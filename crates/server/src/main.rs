//! Gateway and core in one binary, and a small command line for both.

mod clock;
mod gateway;
mod hub;
mod leader;
mod node;
mod standby;
mod wire;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use ostro_core::graph::Dag;
use ostro_proto::MAX_MESSAGE_BYTES;
use ostro_proto::v2::control_client::ControlClient;
use ostro_proto::v2::control_server::ControlServer;
use ostro_proto::v2::{self as proto};
use ostro_store::Store;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{mpsc, watch};
use tonic::transport::{Channel, Server};

/// How long a hand-off, and then requests in flight, may take after a signal to stop.
const GRACE: Duration = Duration::from_secs(5);
/// Reads the node has not answered yet.
const READS: usize = 1000;

const USAGE: &str = "usage:
  ostro-server serve                    needs OSTRO_DATABASE_URL; OSTRO_LISTEN (127.0.0.1:7400), OSTRO_SHARD (0),
                                        OSTRO_ADDRESS (http:// and the listen address), OSTRO_SNAPSHOT_SECS (300)
                                        other addresses need OSTRO_NO_AUTH=yes: nobody is asked who they are
  ostro-server check-flow IR_JSON_FILE ...   needs no server
  ostro-server check-dag GRAPH_JSON_FILE ... the older graph format; needs no server
  ostro-server put-flow IR_JSON_FILE
  ostro-server deactivate FLOW
  ostro-server set-limit NAME CAPACITY
  ostro-server trigger FLOW KEY [PARAMS_JSON]
  ostro-server cancel RUN
  ostro-server get-run RUN
  ostro-server agent-gone AGENT
  ostro-server leader
The others talk to the nodes in OSTRO_SERVERS (http://127.0.0.1:7400), separated by commas.";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info,sqlx=warn".into());
    tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr).init();
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    match arguments.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["serve"] => serve().await,
        ["check-flow", files @ ..] => {
            files.iter().try_for_each(|file| check_flow(file).with_context(|| file.to_string()))
        }
        ["check-dag", files @ ..] => {
            files.iter().try_for_each(|file| check_dag(file).with_context(|| file.to_string()))
        }
        [command, rest @ ..] => control(command, rest).await,
        [] => bail!(USAGE),
    }
}

/// What the server checks when a flow is published.
fn check_flow(file: &str) -> anyhow::Result<()> {
    wire::flow(&std::fs::read_to_string(file)?)?;
    Ok(())
}

fn check_dag(file: &str) -> anyhow::Result<()> {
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
    // Every standby writes snapshots, so a node that runs alone writes none. Electing one writer is left for later.
    let snapshots: u64 = setting("OSTRO_SNAPSHOT_SECS", "300").parse().context("OSTRO_SNAPSHOT_SECS")?;
    let started = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_millis();
    let holder = format!("{listen}/{}/{started}", std::process::id());
    // A name the database would refuse would keep the node from ever leading: refuse it now.
    drop(Store::connect_as(&url, shard, &holder).await.with_context(|| format!("the holder name {holder}"))?);
    // The leader writes on a connection of its own. These are for the journal's tail, which keeps one, reads,
    // snapshots, upkeep and the gateway.
    let plain = Store::connect(&url, shard, 10).await?;
    plain.create().await?; // an existing schema is brought up to date by the next leader
    let node = node::Node {
        url,
        shard,
        holder,
        address: setting("OSTRO_ADDRESS", &format!("http://{listen}")),
        plain: plain.clone(),
        snapshots: Duration::from_secs(snapshots.max(1)),
    };
    let (reads, read_inbox) = mpsc::channel(READS);
    let hub = Arc::new(hub::Hub::new(reads));
    let (stop, stopping) = watch::channel(false);
    let mut node = tokio::spawn({
        let hub = hub.clone();
        async move { node::run(node, &hub, read_inbox, stopping).await }
    });

    let service = ControlServer::new(gateway::Gateway { store: plain, hub: hub.clone() })
        .max_decoding_message_size(MAX_MESSAGE_BYTES);
    let (end, ended) = tokio::sync::oneshot::channel::<()>();
    // Keepalives find out about agents that vanished without closing their connection.
    let server = Server::builder()
        .http2_keepalive_interval(Some(Duration::from_secs(10)))
        .http2_keepalive_timeout(Some(Duration::from_secs(10)))
        .add_service(service)
        .serve_with_shutdown(listen, async { drop(ended.await) });
    tokio::pin!(server);
    let mut terminate = signal(SignalKind::terminate())?;
    tokio::select! {
        result = &mut server => return Ok(result?),
        result = tokio::signal::ctrl_c() => result?,
        _ = terminate.recv() => {}
        // A node that no longer follows or leads would serve as a gateway for ever: let the supervisor restart it.
        ended = &mut node => bail!("the node's task ended: {ended:?}"),
    }
    // A leader commits what it decided, releases its effects and the lease, so that a standby takes over at once.
    stop.send_replace(true);
    if tokio::time::timeout(GRACE, &mut node).await.is_err() {
        tracing::warn!("the node did not stop within {GRACE:?}");
    }
    // Ends the agents' streams, which never end by themselves.
    hub.set_leader(None);
    let _ = end.send(()); // the server may have ended by itself
    if tokio::time::timeout(GRACE, server).await.is_err() {
        tracing::warn!("requests were still open after {GRACE:?}");
    }
    Ok(())
}

fn setting(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.into())
}

/// Tries every node, because only the leader accepts changes.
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
            Err(error) if error.downcast_ref::<tonic::Status>().is_some_and(ostro_proto::is_standby) => {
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
        ("put-flow", [file]) => {
            let ir_json = std::fs::read_to_string(file).with_context(|| file.to_string())?;
            client.put_flow(proto::PutFlowRequest { ir_json }).await?;
        }
        ("deactivate", [flow]) => drop(client.deactivate(proto::DeactivateRequest { flow: (*flow).into() }).await?),
        ("set-limit", [name, capacity]) => {
            let request = proto::SetLimitRequest { name: (*name).into(), capacity: capacity.parse()? };
            client.set_limit(request).await?;
        }
        ("trigger", [flow, key, rest @ ..]) if rest.len() < 2 => {
            let params_json = rest.first().copied().unwrap_or_default().to_owned();
            let request = proto::TriggerRequest { flow: (*flow).into(), key: (*key).into(), params_json };
            let reply = client.trigger(request).await?.into_inner();
            println!("{}\t{}", reply.run, if reply.existed { "existed" } else { "created" });
        }
        ("cancel", [run]) => drop(client.cancel(proto::CancelRequest { run: run.parse()? }).await?),
        ("get-run", [run]) => {
            let reply = client.get_run(proto::GetRunRequest { run: run.parse()? }).await?.into_inner();
            println!("{}\t{}\t{}", reply.state, reply.flow, reply.key);
            for task in reply.tasks {
                println!("{}\t{}\t{}", task.id, task.state, task.attempts);
            }
        }
        ("agent-gone", [agent]) => {
            client.agent_gone(proto::AgentGoneRequest { agent: (*agent).into() }).await?;
        }
        ("leader", []) => {
            let reply = client.leader(proto::LeaderRequest {}).await?.into_inner();
            match reply.epoch {
                Some(epoch) => println!("{epoch}\t{}", reply.address),
                None => println!("nobody leads"),
            }
        }
        _ => bail!(USAGE),
    }
    Ok(())
}
