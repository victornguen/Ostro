//! The runner protocol: JSON lines over a Unix socket the agent listens on. One connection comes from the runner
//! host, which forks a process per attempt; one comes from each such task process.
//!
//! Runner host: it says `{"host": {"protocol": 1, "features": ["secrets"]}}` first, with the number of this protocol and
//! what it can do beyond what every host of that number can. One from before the number says none, which is 1. The agent
//! closes the connection of a host that says another and logs which side is older, and with `OSTRO_CODE` that of a host
//! that says none.
//! Agent → `{"fork": {"id", "entrypoint", "log", "code"}}`; host → `{"forked": {"id", "pid"}}` once the process exists,
//! `{"exited": {"pid", "status"}}` when one of its processes ended.
//!
//! `log` is the absolute path of a file for this attempt alone, left out without storage unless the agent keeps logs
//! (`OSTRO_KEEP_LOGS`). The process makes the file if it is not there, locks it (`flock`) while it still holds the lock
//! on the host's output, and from then on has it as its stdout and stderr and nowhere else. So whatever keeps either
//! stream holds the lock, and a later agent, which waits for both locks, knows that it is there. A process that cannot
//! use the file writes where the host does.
//!
//! `code` is the absolute path of a file with the packed code of the flow's version, for a Python task of a flow that
//! has one, and left out otherwise (`OSTRO_CODE`). The process says `ready` without having looked at it, and imports
//! the entrypoint's module from it once it is told to start.
//!
//! Task process: it says `{"hello": {"id"}}` first, then `{"ready": {}}` once its entrypoint is resolved, or
//! `{"broken": {"reason"}}`. Its user code runs only on `{"start": {"inputs", "params", "partition", "attempt",
//! "idempotency_key", "outputs", "secrets"}}`, and it answers `{"result": {"outputs": [...]}}` or `{"failure": {"retry",
//! "reason"}}`. It then waits: the agent ends it and everything it started, and closes the socket. It exits when its
//! socket closes. An input is `{"name", "value"}` with the value inline, or `{"name", "ref": {...}}`. An output is
//! `{"name", "value"}` inline, or `{"name", "schema"}` for one it wrote to storage: the agent asks storage for the rest.
//!
//! The entrypoint is a Python task's `module:function`, or `{"command": [...]}` for a command task, which the task
//! process starts as its own child, in its own group. The runner resolves a function only if `task` made it a task, in
//! a module that the host has loaded or that `code` holds. It tells the two apart by the leading `{` alone and does
//! not ask which programs may run: the agent does (`OSTRO_COMMANDS`), before it forks, and forks for no Python task
//! with an entrypoint that starts so. Nothing else gives the runner a command: the host forks only on a line of the
//! connection that it opened to the agent's socket, and a task process is told no other entrypoint than its fork's.
//! `outputs` of `start` are the declared ones, `{"name", "inline"}` each, which only a command task needs.
//!
//! `secrets` of `start` are the values of those that the attempt declared, `{name: text}`, left out if it declared none.
//! Nothing before `start` has a value or says that there are any: a host that does not say the feature `secrets` is
//! not asked to fork for such an attempt, as it would run it without them.
//!
//! While its code runs, a task process may ask on its connection for `{"write_url": {"output"}}`, for one of its
//! outputs declared by reference, or `{"read_url": {"input"}}`, for one of its inputs passed by reference. The agent
//! answers `{"write_url": {"output", "url"}}`, `{"read_url": {"input", "url"}}` (for exactly the input's version), or
//! `{"refused": {"reason"}}`, also to such a request with other fields. A URL works for 15 minutes.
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
use crate::secrets::Texts;

pub const LONGEST_LINE: u64 = 1024 * 1024;
/// The runner host finds the socket here.
pub const SOCKET_VARIABLE: &str = "OSTRO_RUNNER_SOCKET";
/// Every variable whose name starts so is the agent's alone: it holds a secret for tasks, or says where they are.
const SECRET_PREFIX: &[u8] = b"OSTRO_SECRET";
/// The pause before the runner host is started again doubles from this, up to `RESTART_MAX`.
const RESTART: Duration = Duration::from_millis(200);
const RESTART_MAX: Duration = Duration::from_secs(10);

/// No `Debug`: a start has secrets in it.
#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ToRunner {
    Fork {
        id: String,
        entrypoint: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        log: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        code: Option<PathBuf>,
    },
    Start {
        inputs: Vec<Value>,
        params: Value,
        partition: Option<String>,
        attempt: u32,
        idempotency_key: String,
        /// What the attempt declared, `{"name", "inline"}` each: a command task has no signature to read it from.
        outputs: Vec<Value>,
        /// The secrets that the attempt declared, by name.
        #[serde(skip_serializing_if = "Texts::is_empty")]
        secrets: Texts,
    },
    WriteUrl {
        output: String,
        url: String,
    },
    ReadUrl {
        input: String,
        url: String,
    },
    Refused {
        reason: String,
    },
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum FromRunner {
    Host(Host),
    Forked {
        id: String,
        pid: u32,
    },
    Exited {
        pid: u32,
        status: i64,
    },
    Hello {
        id: String,
    },
    Ready {},
    Broken {
        reason: String,
    },
    Result {
        outputs: Vec<Output>,
    },
    Failure {
        retry: bool,
        reason: String,
    },
    /// Its fields as sent: one that names more than the output, a version say, is refused, not skipped, so that the
    /// task does not wait for an answer that never comes.
    WriteUrl(serde_json::Map<String, Value>),
    /// As `WriteUrl`, for an input.
    ReadUrl(serde_json::Map<String, Value>),
}

/// Takes fields it does not know, unlike the others: a later host may say more, and is to be refused for its number and
/// not as a line that does not parse.
#[derive(Debug, Deserialize)]
pub struct Host {
    /// `None` from a host from before the number.
    pub protocol: Option<u32>,
    /// What it can do beyond what every host of that number can. Left out by one from before there were any.
    #[serde(default)]
    pub features: Vec<String>,
}

/// One of the two, which the agent checks against what the attempt declared.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Output {
    pub name: String,
    /// Kept as written: it goes to the core as JSON text. `null` is a value.
    #[serde(default, deserialize_with = "present")]
    pub value: Option<Box<RawValue>>,
    /// Of an output written to storage, kept as written.
    #[serde(default, deserialize_with = "present")]
    pub schema: Option<Box<RawValue>>,
}

/// A field that is there, even as `null`: `Option` alone would read `null` as absent.
fn present<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<Box<RawValue>>, D::Error> {
    Box::<RawValue>::deserialize(deserializer).map(Some)
}

pub type Conn = u64;
/// Lines to one connection. Dropping it closes the connection.
pub type Writer = mpsc::Sender<String>;
/// The number of the runner protocol this agent speaks. It is raised by a change that an agent or a host written for
/// the number before could not live with.
pub const PROTOCOL: u32 = 1;
/// What a host from before the number speaks, whatever [`PROTOCOL`] becomes.
pub const UNSAID: u32 = 1;
/// The most lines that may wait for one connection to read them: more than the attempts a runner host is asked to fork
/// at once, and far more than a task that reads its answers ever leaves unread. A task that asks without reading
/// cannot grow the agent's memory past it.
pub const PENDING_LINES: usize = 4_096;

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
            Self::Host(_) => "host",
            Self::Forked { .. } => "forked",
            Self::Exited { .. } => "exited",
            Self::Hello { .. } => "hello",
            Self::Ready {} => "ready",
            Self::Broken { .. } => "broken",
            Self::Result { .. } => "result",
            Self::Failure { .. } => "failure",
            Self::WriteUrl(_) => "write_url",
            Self::ReadUrl(_) => "read_url",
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
        let (writer, mut lines) = mpsc::channel::<String>(PENDING_LINES);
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
            for_others(&mut command);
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

/// Takes out of a command's environment what is the agent's alone. Tasks get URLs, never the agent's storage settings,
/// and nothing by which they could pass for it.
pub fn for_others(command: &mut Command) {
    for variable in crate::storage::VARIABLES.iter().chain(&ostro_proto::TOKEN_VARIABLES) {
        command.env_remove(variable);
    }
    for (variable, _) in std::env::vars_os() {
        if variable.as_encoded_bytes().starts_with(SECRET_PREFIX) {
            command.env_remove(variable);
        }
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

    /// An output by reference says its name and schema, nothing of what storage says: no uri, version or size.
    #[test]
    fn an_output_is_a_value_or_a_schema_and_nothing_storage_says() {
        let outputs = |line: &str| match serde_json::from_str::<FromRunner>(line) {
            Ok(FromRunner::Result { outputs }) => Some(outputs),
            _ => None,
        };
        let read = outputs(r#"{"result": {"outputs": [{"name": "a", "value": null}, {"name": "b", "schema": {}}]}}"#);
        let read = read.unwrap();
        assert_eq!(read[0].value.as_ref().map(|value| value.get()), Some("null"));
        assert!(read[0].schema.is_none() && read[1].value.is_none());
        assert_eq!(read[1].schema.as_ref().map(|schema| schema.get()), Some("{}"));
        let claim = r#"{"result": {"outputs": [{"name": "b", "schema": {}, "version_id": "v"}]}}"#;
        assert!(outputs(claim).is_none(), "a task said which version it wrote");
    }
}
