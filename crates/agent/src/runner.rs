//! The runner protocol: JSON lines over a Unix socket the agent listens on. One connection comes from the runner
//! host, which forks a process per attempt; one comes from each such task process.
//!
//! Runner host: it says `{"host": {}}` first. Agent → `{"fork": {"id", "entrypoint"}}`; host → `{"forked": {"id",
//! "pid"}}` once the process exists, `{"exited": {"pid", "status"}}` when one of its processes ended.
//!
//! Task process: it says `{"hello": {"id"}}` first, then `{"ready": {}}` once its entrypoint is resolved, or
//! `{"broken": {"reason"}}`. Its user code runs only on `{"start": {"inputs", "params", "partition", "attempt",
//! "idempotency_key"}}`, and it answers `{"result": {"outputs": [{"name", "value"}]}}` or `{"failure": {"retry",
//! "reason"}}`. It then waits: the agent ends it and everything it started, and closes the socket. It exits when its
//! socket closes. An input is `{"name", "value"}` with the value inline, or `{"name", "ref": {...}}`.
//!
//! `id` is a secret the agent makes per attempt: whoever presents it gets the attempt's inputs and answers for it. It
//! is good for one connection. The host must not keep it. Only the host the agent started may say `host` (checked
//! by the peer's pid), and only once; without a host command, the first to say it. A message that does not fit its
//! sender closes the connection. A line longer than `LONGEST_LINE` or one that does not parse is logged and skipped.
//! The socket is in a directory only the agent's user may enter.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;
use tokio::process::Command;
use tokio::sync::{mpsc, watch};
use tokio::time::sleep;
use tracing::{error, info, warn};

use crate::procs::{self, Proc};

pub const LONGEST_LINE: u64 = 1024 * 1024;
/// The runner host finds the socket here.
pub const SOCKET_VARIABLE: &str = "OSTRO_RUNNER_SOCKET";
/// The pause before the runner host is started again doubles from this, up to `RESTART_MAX`.
const RESTART: Duration = Duration::from_millis(200);
const RESTART_MAX: Duration = Duration::from_secs(10);

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ToRunner {
    Fork { id: String, entrypoint: String },
    Start { inputs: Vec<Value>, params: Value, partition: Option<String>, attempt: u32, idempotency_key: String },
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum FromRunner {
    Host {},
    Forked { id: String, pid: u32 },
    Exited { pid: u32, status: i64 },
    Hello { id: String },
    Ready {},
    Broken { reason: String },
    Result { outputs: Vec<Output> },
    Failure { retry: bool, reason: String },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Output {
    pub name: String,
    /// Kept as written: it goes to the core as JSON text.
    pub value: Box<RawValue>,
}

pub type Conn = u64;
/// Lines to one connection. Dropping it closes the connection.
pub type Writer = mpsc::UnboundedSender<String>;

pub enum Event {
    /// With the peer's pid, where the platform tells it.
    Opened(Conn, Writer, Option<u32>),
    Line(Conn, FromRunner),
    Closed(Conn),
}

impl FromRunner {
    /// Logged instead of the message, which may carry a secret.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Host {} => "host",
            Self::Forked { .. } => "forked",
            Self::Exited { .. } => "exited",
            Self::Hello { .. } => "hello",
            Self::Ready {} => "ready",
            Self::Broken { .. } => "broken",
            Self::Result { .. } => "result",
            Self::Failure { .. } => "failure",
        }
    }
}

pub fn line(message: &ToRunner) -> String {
    // Serializing these types cannot fail: they hold only strings, numbers and JSON values.
    serde_json::to_string(message).unwrap_or_default()
}

/// Listens in `directory`, which only this user may enter. A stale socket of an earlier agent is replaced.
pub fn listen(directory: &Path) -> anyhow::Result<(UnixListener, PathBuf)> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::create_dir_all(directory)?;
    std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700))?;
    let path = directory.join("sock");
    drop(std::fs::remove_file(&path));
    let listener = UnixListener::bind(&path).map_err(|error| {
        // A Unix socket path is limited to about 104 bytes, which a deep directory exceeds.
        anyhow::anyhow!("cannot listen on {} ({} bytes): {error}", path.display(), path.as_os_str().len())
    })?;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
    Ok((listener, path))
}

/// A connection that has not sent its first line within `first_line` is closed.
pub async fn serve(listener: UnixListener, events: mpsc::Sender<Event>, first_line: Duration) {
    let mut next: Conn = 0;
    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(error) => {
                warn!("cannot accept a runner connection: {error}");
                sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        next += 1;
        let conn = next;
        let pid = stream.peer_cred().ok().and_then(|credentials| credentials.pid()).and_then(|pid| pid.try_into().ok());
        let (read, mut write) = stream.into_split();
        let (writer, mut lines) = mpsc::unbounded_channel::<String>();
        if events.send(Event::Opened(conn, writer, pid)).await.is_err() {
            return;
        }
        let reading = {
            let events = events.clone();
            tokio::spawn(async move {
                read_lines(conn, read, &events, first_line).await;
                drop(events.send(Event::Closed(conn)).await);
            })
        };
        let events = events.clone();
        // When the agent drops the connection's writer, the connection closes in both directions.
        tokio::spawn(async move {
            while let Some(line) = lines.recv().await {
                if write.write_all(format!("{line}\n").as_bytes()).await.is_err() {
                    break;
                }
            }
            drop(write.shutdown().await);
            reading.abort();
            drop(events.send(Event::Closed(conn)).await);
        });
    }
}

async fn read_lines(conn: Conn, read: impl AsyncRead + Unpin, events: &mpsc::Sender<Event>, first_line: Duration) {
    let mut reader = BufReader::new(read);
    let mut buffer = Vec::new();
    // Until a line parses, one deadline from the connect: a connection that has not said who it is holds a place
    // among the few the agent allows, so junk cannot keep it.
    let mut until = Some(tokio::time::Instant::now() + first_line);
    loop {
        buffer.clear();
        let mut limited = (&mut reader).take(LONGEST_LINE + 1);
        let reading = limited.read_until(b'\n', &mut buffer);
        let read = match until {
            Some(until) => match tokio::time::timeout_at(until, reading).await {
                Ok(read) => read,
                Err(_) => {
                    warn!(conn, "closed a runner connection that said nothing in time");
                    return;
                }
            },
            None => reading.await,
        };
        match read {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
        if !buffer.ends_with(b"\n") && buffer.len() as u64 > LONGEST_LINE {
            if until.is_some() {
                warn!(conn, "closed a runner connection whose first line is longer than {LONGEST_LINE} bytes");
                return;
            }
            warn!(conn, "skipped a runner line longer than {LONGEST_LINE} bytes");
            if !skip_line(&mut reader).await {
                return;
            }
            continue;
        }
        match serde_json::from_slice::<FromRunner>(&buffer) {
            Ok(message) => {
                until = None;
                if events.send(Event::Line(conn, message)).await.is_err() {
                    return;
                }
            }
            // Its text may quote what the line holds, a secret among it.
            Err(error) if until.is_some() => {
                warn!(conn, kind = ?error.classify(), column = error.column(), "closed a runner connection whose first line does not parse");
                return;
            }
            Err(error) => {
                warn!(conn, kind = ?error.classify(), column = error.column(), "skipped a runner line that does not parse");
            }
        }
    }
}

/// Reads up to the end of the line. False at the end of the stream.
async fn skip_line(reader: &mut (impl tokio::io::AsyncBufRead + Unpin)) -> bool {
    let mut chunk = Vec::new();
    loop {
        chunk.clear();
        match reader.take(LONGEST_LINE).read_until(b'\n', &mut chunk).await {
            Ok(0) | Err(_) => return false,
            Ok(_) if chunk.ends_with(b"\n") => return true,
            Ok(_) => {}
        }
    }
}

/// Keeps the runner host running: starts the command, and again after it dies, with a growing pause. On `stop`, ends
/// the host and everything it started. Its output goes to `output`, which also tells the next agent whether any of
/// its processes still lives (see `spool::PROCESSES`).
pub async fn supervise(
    command: Vec<String>,
    socket: PathBuf,
    directory: PathBuf,
    output: std::fs::File,
    grace: Duration,
    host_pid: watch::Sender<Option<u32>>,
    mut stop: watch::Receiver<bool>,
) {
    let Some((program, arguments)) = command.split_first() else { return };
    let mut pause = RESTART;
    loop {
        let started = tokio::time::Instant::now();
        let spawned = (|| {
            let mut command = Command::new(program);
            command.args(arguments).env(SOCKET_VARIABLE, &socket).stdin(Stdio::null());
            command.stdout(output.try_clone()?).stderr(output.try_clone()?);
            // Its own group, so that Ctrl+C reaches only the agent, which then ends it.
            command.process_group(0).spawn()
        })();
        let mut child = match spawned {
            Ok(child) => child,
            Err(error) => {
                error!("cannot start the runner host {program}: {error}");
                if wait_or_stop(&mut stop, pause).await {
                    return;
                }
                pause = (pause * 2).min(RESTART_MAX);
                continue;
            }
        };
        host_pid.send_replace(child.id());
        let host = match child.id() {
            Some(pid) => match procs::identify(pid, None).await {
                Ok(found) => found,
                Err(error) => {
                    error!("cannot identify the runner host, so a later agent cannot end it: {error}");
                    None
                }
            },
            None => None,
        };
        if let Some(host) = &host
            && let Err(error) = crate::spool::record_host(&directory, host)
        {
            error!("cannot record the runner host: {error}");
        }
        info!(pid = child.id(), "runner host started");
        let stopped = tokio::select! {
            status = child.wait() => {
                warn!("the runner host ended: {status:?}");
                false
            }
            () = stopped(&mut stop) => true,
        };
        if stopped {
            end(host, grace).await;
            drop(child.wait().await);
            return;
        }
        if started.elapsed() > RESTART_MAX {
            pause = RESTART;
        }
        if wait_or_stop(&mut stop, pause).await {
            return;
        }
        pause = (pause * 2).min(RESTART_MAX);
    }
}

/// True if told to stop meanwhile.
async fn wait_or_stop(stop: &mut watch::Receiver<bool>, pause: Duration) -> bool {
    tokio::select! {
        () = sleep(pause) => false,
        () = stopped(stop) => true,
    }
}

/// Also when the agent is gone. The value's guard is dropped at once: it must not be held across an await.
async fn stopped(stop: &mut watch::Receiver<bool>) {
    drop(stop.wait_for(|stop| *stop).await.map(|_| ()));
}

async fn end(host: Option<Proc>, grace: Duration) {
    let Some(host) = host else { return };
    while let Err(error) = procs::end(std::slice::from_ref(&host), grace).await {
        error!("cannot end the runner host: {error}");
        sleep(Duration::from_secs(1)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Only the agent says whose a failure is: a task process that claims otherwise is not heard.
    #[test]
    fn a_task_process_cannot_say_its_failure_is_not_its_own() {
        let own = r#"{"failure": {"retry": true, "reason": "ValueError: x"}}"#;
        assert!(serde_json::from_str::<FromRunner>(own).is_ok());
        let claim = r#"{"failure": {"retry": true, "reason": "ValueError: x", "infra": true}}"#;
        assert!(serde_json::from_str::<FromRunner>(claim).is_err());
    }
}
