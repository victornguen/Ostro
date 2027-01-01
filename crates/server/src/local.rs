//! One run of one compiled flow on this machine: the real node and gateway on a journal in memory, for a program that
//! supervises them and starts the agent. This one starts nothing, and nothing of the run is kept.
//!
//! What it says on standard output, a JSON object per line:
//! - `{"listening": "unix:/..."}`, the address for the agent. The run exists by then, and nobody else could have made
//!   one before it.
//! - `{"seq": n, "fact": {...}}` for every committed fact from the node's first, `fact` in the journal's own bytes.
//!
//! There is no line for the run's id or its end, because the facts say both, and one account cannot contradict itself:
//! the run is the one of the first `run_created`, and it has ended with the `run_finished` that names it.
//!
//! Every way to end but success exits with 1 and says why on the last line of standard error. Success, 0, says two
//! things: the run has ended, whatever its end, and every fact was printed.
//!
//! What it hears on standard input: the line `cancel`, and the end of input, which stops it, as SIGTERM, SIGINT, SIGHUP
//! and SIGQUIT do. SIGKILL cannot be heard, and leaves the socket's file.
//! It does not stop by itself when the run has ended. The agent may still wait for the answer to its last result, and
//! would look for a server that is gone; only the supervisor knows when it has stopped the agent and read enough.

use std::collections::BTreeMap;
use std::future::poll_fn;
use std::io::{self, BufRead as _, ErrorKind, Write as _};
use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use anyhow::{Context, anyhow, bail, ensure};
use ostro_core::fact::{self, FEATURES, Fact};
use ostro_core::ir::Flow;
use ostro_core::leader::{Input, scheduled_key};
use ostro_core::model::RunId;
use ostro_proto::MAX_MESSAGE_BYTES;
use ostro_proto::v2::control_server::ControlServer;
use ostro_store::Store;
use serde_json::Value as Json;
use tokio::net::{UnixSocket, UnixStream};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};
use tokio_stream::wrappers::UnixListenerStream;
use tonic::service::Routes;
use tonic::transport::Server;
use tonic::{Code, Status};
use tracing::warn;

use crate::gateway::Gateway;
use crate::hub::Hub;
use crate::identity::{self, Callers};
use crate::keep::Keep;
use crate::node::{self, Node};
use crate::standby::PAGE;
use crate::{GRACE, READS, clock, wire};

/// How often the journal is read for facts to print. A journal in memory notifies nobody.
const POLL: Duration = Duration::from_millis(20);
/// The first ask for the lease finds it free: more than this means that something is broken.
const LEADS: Duration = Duration::from_secs(10);

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    params: Json,
    /// Of any type, because the parser's words on a wrong one would repeat the value.
    #[serde(default)]
    partition: Json,
}

/// What is asked for, checked as far as it can be before anything runs.
struct Asked {
    /// Without its schedule.
    flow: Flow,
    limits: BTreeMap<String, u32>,
    params_json: String,
    partition: Option<String>,
}

/// A refusal without the code and the metadata, which are for clients.
fn refusal(status: Status) -> anyhow::Error {
    anyhow!("{}", status.message())
}

fn read(path: &Path) -> anyhow::Result<String> {
    std::fs::read_to_string(path).with_context(|| path.display().to_string())
}

/// The flows of the compiler's output in `directory`: its JSON files but for the limits.
fn compiled(directory: &Path) -> anyhow::Result<Vec<String>> {
    let entries = std::fs::read_dir(directory).with_context(|| directory.display().to_string())?;
    let mut flows = Vec::new();
    for entry in entries {
        let name = entry?.file_name();
        if let Some(flow) = name.to_str().and_then(|name| name.strip_suffix(".json")).filter(|flow| *flow != "limits") {
            flows.push(flow.to_owned());
        }
    }
    flows.sort();
    Ok(flows)
}

fn asked(directory: &Path, id: &str, request: &Path) -> anyhow::Result<Asked> {
    let shown = format!("the request in {}", request.display());
    let text = std::fs::read_to_string(request).with_context(|| shown.clone())?;
    let form = r#"it must be {"params": {...}, "partition": null or a text such as "2026-12-17"}"#;
    // Never a value from the file, not even one in the wrong place: it may be a secret.
    let request: Request = match serde_json::from_str(&text) {
        Err(error) if !error.is_data() => bail!("{shown} is not JSON ({error}): {form}"),
        _ if !text.trim_start().starts_with('{') => bail!("{shown} is not a JSON object: {form}"),
        Err(error) => bail!("{shown} does not fit ({error}): {form}"),
        Ok(request) => request,
    };
    let partition = match request.partition {
        Json::Null => None,
        Json::String(partition) => Some(partition),
        _ => bail!("{shown} does not fit (the partition is neither null nor a text): {form}"),
    };
    let params_json = request.params.to_string();
    let params = wire::params(&params_json).map_err(refusal).context(shown)?;

    // Looked up among the names there are, so that no name reaches another file.
    let known = compiled(directory)?;
    if !known.iter().any(|flow| flow == id) {
        let known = if known.is_empty() { "no flow at all".into() } else { known.join(", ") };
        bail!("there is no flow `{id}` in {}: it has {known}", directory.display());
    }
    let file = directory.join(format!("{id}.json"));
    let flow = wire::flow(&read(&file)?).map_err(refusal).with_context(|| format!("`{id}`"))?;
    ensure!(flow.id() == id, "{} describes the flow `{}`: compile again", file.display(), flow.id());

    // The core refuses this too, but only a node that already runs.
    let absent = flow.ir().declared().filter(|(name, default)| default.is_none() && params.get(name).is_none());
    let absent: Vec<_> = absent.map(|(name, _)| name.as_str()).collect();
    ensure!(
        absent.is_empty(),
        "`{id}`: no value for the parameters {}, which the flow declares without a default",
        absent.join(", ")
    );

    let partition = match (&partition, &flow.ir().schedule) {
        (None, _) => None,
        (Some(_), None) => {
            bail!("`{id}` has no schedule, so none of its runs has a partition on a worker: leave the partition out")
        }
        // The text that a scheduled run of that time has, however it was named here.
        (Some(text), Some(schedule)) => {
            Some(schedule.due(text).map(scheduled_key).map_err(|why| anyhow!("`{id}`: {why}"))?)
        }
    };
    // With its schedule the flow would get scheduled runs beside this one, under the keys that production gives them.
    // A task that writes outside once per idempotency key, which is made of the run's, could then make production's
    // own run skip its write.
    let mut ir = flow.ir().clone();
    ir.schedule = None;
    let flow = Flow::new(ir).with_context(|| format!("`{id}`"))?;

    let file = directory.join("limits.json");
    let limits: BTreeMap<String, u32> =
        serde_json::from_str(&read(&file)?).with_context(|| file.display().to_string())?;
    for name in limits.keys() {
        wire::check_name("limit", name).map_err(refusal).with_context(|| file.display().to_string())?;
    }
    // The task would wait for ever for a limit that nobody has set.
    for task in flow.tasks() {
        if let Some(limit) = task.limits.iter().find(|limit| !limits.contains_key(&limit.name)) {
            bail!(
                "`{id}`: the task `{}` holds the limit `{}`, which has no capacity in {}: compile the flow's module \
                 again, into a directory of its own",
                task.id,
                limit.name,
                file.display()
            );
        }
    }
    Ok(Asked { flow, limits, params_json, partition })
}

/// The socket's file, which goes with this.
struct Bound(PathBuf);

impl Drop for Bound {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_file(&self.0) {
            warn!("cannot remove {}: {error}", self.0.display());
        }
    }
}

/// Refuses `directory`, whose path has no links, if others could change what is in it, or put another socket in the
/// place of the node's in `beside`, its parent. Whoever does that gives the agent its orders, and the agent runs this
/// user's tasks as they say. What the modes do not show, such as an access control list, is not looked for.
fn guarded(directory: &Path, beside: &Path) -> anyhow::Result<()> {
    // The standard library does not say who the user is, but the system says it of the other end of a socket.
    let user = UnixStream::pair()?.0.peer_cred()?.uid();
    let private = "compile into a directory inside one that only you can enter, such as `mktemp -d` makes";
    // Not `metadata`: the owner of a directory on the way can have put a link to a good one in its place by now.
    let read = |at: &Path| std::fs::symlink_metadata(at).with_context(|| at.display().to_string());
    // The compiler makes `directory` as the umask says, often writable by the group: no harm where nobody can reach it.
    let hidden = read(beside)?.mode() & 0o011 == 0;
    for at in directory.ancestors() {
        let (found, shown) = (read(at)?, at.display());
        ensure!(found.is_dir(), "{shown} is not a directory, or no longer: {private}");
        // Above the socket's directory it is enough that nobody else can put another in the place of the one below: root
        // may, and in a sticky directory only the owner of an entry or of the directory. In the socket's directory and in
        // the compiler's output others could also add a file, sticky or not.
        let above = at != directory && at != beside;
        let trusted = found.uid() == user || at != beside && found.uid() == 0;
        ensure!(trusted, "{shown} belongs to another user, who could decide what runs here: {private}");
        let excused = above && found.mode() & 0o1000 != 0 || at == directory && hidden;
        let closed = found.mode() & 0o022 == 0 || excused;
        // In the compiler's output the files count too: under a umask that leaves the directory open they are as open.
        let forbid = if at == directory {
            "or forbid it there and for the files in it with `chmod -R go-w`"
        } else {
            "or forbid it with `chmod go-w`"
        };
        ensure!(closed, "other users can write in {shown}, and so decide what runs here: {private}, {forbid}");
    }
    Ok(())
}

/// `directory` without links, and where the socket goes: beside it.
fn place(directory: &Path) -> anyhow::Result<(PathBuf, PathBuf)> {
    // First, and from here on under this name only: a link could be turned elsewhere after the checks.
    let directory = directory.canonicalize().with_context(|| directory.display().to_string())?;
    let beside = directory.parent().context("the compiler's output is the root directory")?;
    guarded(&directory, beside)?;
    let path = beside.join(format!("ostro-{}.sock", std::process::id()));
    // The only thing that this refuses in a path without a zero byte is its length, which differs between systems.
    if std::os::unix::net::SocketAddr::from_pathname(&path).is_err() {
        let (shown, bytes) = (path.display(), path.as_os_str().len());
        bail!(
            "the socket's path {shown} is too long: it has {bytes} bytes, and a socket's may have about 100; compile \
             into a directory inside one with a shorter path"
        );
    }
    // `bind` alone does not do: on macOS it follows a link that leads nowhere and makes the socket there.
    match std::fs::symlink_metadata(&path) {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok((directory, path)),
        Err(error) => Err(error).with_context(|| path.display().to_string()),
        Ok(_) => bail!("{} is there already, perhaps from a run that was killed: remove it", path.display()),
    }
}

/// The socket at `path`, its file, and its address. Nobody can connect before it listens, and by then its file is its
/// user's alone.
fn bind(path: PathBuf) -> anyhow::Result<(UnixSocket, Bound, String)> {
    let shown = path.display().to_string();
    // The addresses of servers are given to agents and clients as text separated by commas.
    let text = path.to_str().filter(|path| !path.contains(','));
    let address = format!("unix:{}", text.with_context(|| format!("no address can name {shown}"))?);
    let socket = UnixSocket::new_stream()?;
    socket.bind(&path).with_context(|| format!("cannot listen on {shown}"))?;
    let bound = Bound(path);
    std::fs::set_permissions(&bound.0, std::fs::Permissions::from_mode(0o600)).context(shown)?;
    Ok((socket, bound, address))
}

/// Prints on a thread of its own: a reader that has stopped reading must not keep the node from ending. The second
/// answers once everything is printed or something could not be.
fn printer() -> (mpsc::Sender<Vec<u8>>, oneshot::Receiver<io::Result<()>>) {
    let (lines, mut waiting) = mpsc::channel::<Vec<u8>>(1);
    let (done, printed) = oneshot::channel();
    std::thread::spawn(move || {
        let mut out = io::stdout();
        let mut written = Ok(());
        while written.is_ok()
            && let Some(text) = waiting.blocking_recv()
        {
            written = out.write_all(&text).and_then(|()| out.flush());
        }
        drop(done.send(written));
    });
    (lines, printed)
}

/// What the printer answered, as the error of the command.
fn whole(printed: Result<io::Result<()>, oneshot::error::RecvError>) -> anyhow::Result<()> {
    let written = printed.unwrap_or_else(|_| Err(io::Error::other("its thread ended")));
    written.map_err(|error| anyhow!("not every fact was printed: cannot write to standard output: {error}"))
}

/// Every `cancel` on standard input; closed at its end. On a thread, which a read that waits does not keep from ending
/// with the process.
fn cancels() -> mpsc::Receiver<()> {
    let (said, heard) = mpsc::channel(1);
    std::thread::spawn(move || {
        for line in io::stdin().lock().split(b'\n').map_while(Result::ok) {
            if line.trim_ascii() != b"cancel" {
                warn!("ignored a line on standard input: it takes only `cancel`");
            } else if said.blocking_send(()).is_err() {
                return;
            }
        }
    });
    heard
}

/// The journal as it is printed.
struct Printed {
    store: Store,
    seq: i64,
    run: RunId,
    /// The end of the run is among what was read.
    ended: bool,
}

impl Printed {
    /// The lines of the facts not read yet, a page at most. Empty: there are none.
    async fn next(&mut self) -> anyhow::Result<Vec<u8>> {
        let mut text = Vec::new();
        for entry in self.store.read_after(self.seq, PAGE).await? {
            write!(text, r#"{{"seq":{},"fact":"#, entry.seq)?;
            text.extend_from_slice(&entry.payload);
            text.extend_from_slice(b"}\n");
            let fact = fact::decode(&entry.kind, &entry.payload)?;
            self.ended |= matches!(fact, Fact::RunFinished { run, .. } if run == self.run);
            self.seq = entry.seq;
        }
        Ok(text)
    }
}

/// What a node on a cluster is given by its operators, and then the run.
async fn trigger(gateway: &Gateway, asked: Asked) -> anyhow::Result<RunId> {
    let leads = async {
        while gateway.hub.leader().is_none() {
            sleep(Duration::from_millis(1)).await;
        }
    };
    timeout(LEADS, leads).await.context("the node does not lead")?;
    let id = asked.flow.id().to_owned();
    let features = FEATURES.map(|feature| Input::EnableFeature { name: feature.name().into() });
    let limits = asked.limits.into_iter().map(|(name, capacity)| Input::SetLimit { name, capacity });
    for input in features.into_iter().chain(limits).chain([Input::PutFlow(asked.flow)]) {
        gateway.decide(input, None).await.map_err(refusal)?;
    }
    let key = format!("local-{}-{}", clock::wall(), std::process::id());
    let (run, _) = gateway.create(id, key, &asked.params_json, asked.partition, None).await.map_err(refusal)?;
    Ok(run)
}

/// Whether the run is being cancelled or has ended. If not, the node does not lead at the moment, as after this machine
/// slept, and the caller asks again.
async fn cancel(gateway: &Gateway, run: RunId) -> bool {
    match gateway.decide(Input::Cancel { run }, None).await {
        Ok(_) => true,
        Err(status) => status.code() == Code::NotFound,
    }
}

/// Runs `flow` from the compiler's output in `directory`, until standard input ends. An error if the run has not ended by
/// then. `request` is the path of a file: every user of the machine can read a process's arguments, and parameters may
/// hold secrets.
pub async fn run(directory: &Path, flow: &str, request: &Path) -> anyhow::Result<()> {
    let (directory, path) = place(directory)?;
    let asked = asked(&directory, flow, request)?;
    // From here on a signal waits until it is asked for, so none of these leaves the socket's file behind.
    let signals = [SignalKind::terminate(), SignalKind::interrupt(), SignalKind::hangup(), SignalKind::quit()];
    let mut signals = signals.into_iter().map(signal).collect::<io::Result<Vec<_>>>()?;
    let (socket, _bound, address) = bind(path)?;

    let store = Store::memory();
    let node = Node {
        url: None,
        shard: 0,
        // Short whatever the address is: the journal refuses a long one.
        holder: "local".into(),
        address: address.clone(),
        plain: store.clone(),
        snapshots: Duration::from_secs(300),
        keep: Keep::default(),
    };
    let (reads, read_inbox) = mpsc::channel(READS);
    let hub = Arc::new(Hub::new(reads));
    let (stop, stopping) = watch::channel(false);
    let mut node = tokio::spawn({
        let hub = hub.clone();
        async move { node::run(node, &hub, read_inbox, stopping).await }
    });
    let gateway = Gateway { store: store.clone(), hub: hub.clone(), keep: Keep::default() };
    let run = trigger(&gateway, asked).await?;

    let (end, mut ended) = watch::channel(false);
    let service = ControlServer::new(gateway.clone()).max_decoding_message_size(MAX_MESSAGE_BYTES);
    let incoming = UnixListenerStream::new(socket.listen(128)?);
    let ending = async move { node::stopped(&mut ended).await };
    // Nobody is asked: only this user reaches the socket.
    let service = identity::asked(Callers::default(), Routes::new(service));
    let mut server = tokio::spawn(Server::builder().add_routes(service).serve_with_incoming_shutdown(incoming, ending));

    // A send fails only after the printer has: what it answers says why.
    let (lines, mut printed) = printer();
    let first = serde_json::json!({ "listening": address });
    drop(lines.send(format!("{first}\n").into_bytes()).await);
    let mut journal = Printed { store, seq: 0, run, ended: false };
    let (mut cancels, mut cancelling) = (cancels(), false);
    let mut poll = interval(POLL);
    poll.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        let signalled = poll_fn(|context| {
            let any = signals.iter_mut().any(|signal| signal.poll_recv(context).is_ready());
            if any { Poll::Ready(()) } else { Poll::Pending }
        });
        tokio::select! {
            said = cancels.recv() => match said {
                Some(()) => cancelling = !cancel(&gateway, run).await,
                None => break,
            },
            () = signalled => break,
            _ = poll.tick() => {
                if cancelling {
                    cancelling = !cancel(&gateway, run).await;
                }
                // No room: what was read before is not printed yet.
                if lines.capacity() > 0 {
                    let text = journal.next().await?;
                    if !text.is_empty() {
                        drop(lines.send(text).await);
                    }
                }
                ensure!(!hub.reads.is_closed(), "the node stopped by itself");
            }
            result = &mut printed => return whole(result),
            result = &mut server => bail!("the server ended: {result:?}"),
        }
    }

    // As `serve` ends. The node commits what it decided, so only then is the journal at its end.
    stop.send_replace(true);
    if timeout(GRACE, &mut node).await.is_err() {
        warn!("the node did not stop within {GRACE:?}");
    }
    let rest = async {
        loop {
            let text = journal.next().await?;
            if text.is_empty() || lines.send(text).await.is_err() {
                break;
            }
        }
        drop(lines);
        whole(printed.await)
    };
    let rest = timeout(GRACE, rest).await;
    hub.set_leader(None);
    end.send_replace(true);
    if timeout(GRACE, server).await.is_err() {
        warn!("requests were still open after {GRACE:?}");
    }
    rest.context("nobody read the last facts")??;
    ensure!(journal.ended, "stopped before the run ended");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// As the path is when somebody has put a link in it after it was resolved. What the link leads to is good.
    #[tokio::test]
    async fn a_link_on_the_resolved_path_is_refused_whatever_it_leads_to() {
        let temp = std::env::temp_dir().canonicalize().unwrap().join(format!("ostro_u_link_{}", std::process::id()));
        let good = temp.join("good/in/ir");
        std::fs::create_dir_all(&good).unwrap();
        for directory in [temp.clone(), temp.join("good"), temp.join("good/in"), good.clone()] {
            std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        std::os::unix::fs::symlink("good", temp.join("above")).unwrap();
        std::os::unix::fs::symlink("good/in", temp.join("beside")).unwrap();
        std::os::unix::fs::symlink("good/in/ir", temp.join("itself")).unwrap();
        let check =
            |directory: &Path| guarded(directory, directory.parent().unwrap()).map_err(|error| error.to_string());
        let said = [("above", "above/in/ir"), ("beside", "beside/ir"), ("itself", "itself")]
            .map(|(link, directory)| (temp.join(link), check(&temp.join(directory))));
        let fine = check(&good);
        std::fs::remove_dir_all(&temp).unwrap();
        assert_eq!(fine, Ok(()));
        for (link, said) in said {
            let said = said.unwrap_err();
            assert!(said.starts_with(&format!("{} is not a directory", link.display())), "{said}");
        }
    }
}
