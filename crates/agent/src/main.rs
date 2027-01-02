//! Runs tasks for the control plane: one agent per worker, user code only in the runner's processes.

mod agent;
mod code;
mod logs;
mod procs;
mod runner;
mod secrets;
mod spool;
mod storage;

use std::ffi::OsStr;
use std::fs::OpenOptions;
use std::io::IsTerminal as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use ostro_proto::{LONGEST_NAME, MOST_CAPACITY, OwnToken, v2 as proto};
use rustix::process::{Resource, Rlimit, getrlimit};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, sleep};
use tracing::{info, warn};

use crate::agent::{Agent, Settings};
use crate::secrets::Store;
use crate::spool::{PROCESSES, Spool};
use crate::storage::{AgentStorage as _, Directory, Objects, Storage, VARIABLES};

const TABLE_REQUIRED: &str = "the agent must be able to read every process in the process table, process 1 \
included: on Linux /proc mounted without hidepid (a capability to read past hidepid is not supported)";

const USAGE: &str = "usage: ostro-agent [RUNNER HOST COMMAND...]
The agent starts the runner host command, and again whenever it ends; it finds the agent's socket in
OSTRO_RUNNER_SOCKET. Without a command, a runner host started otherwise may connect to the socket.
Settings, from the environment:
  OSTRO_AGENT           required                this agent's name: unique to this machine and kept across
                                                restarts of the agent on it. Results are accepted only from the
                                                agent an attempt was assigned to, so a restarted agent needs it to
                                                deliver its spool; a confirmed death names an identity that never
                                                comes back, so a new machine never reuses a dead one's name (in
                                                Kubernetes: the pod's UID, not its name)
  OSTRO_AGENT_DIR       required                results not delivered yet, records, and the runner socket
  OSTRO_SERVERS         http://127.0.0.1:7400   nodes of the control plane, separated by commas
  OSTRO_TOKEN_FILE, OSTRO_TOKEN
                        none                    the token by which the servers know this agent, if they ask who calls:
                                                the file that holds it (a line end is left out), read again at every
                                                connection, or the token itself. The file wins. Neither is given to
                                                tasks, but a task runs as the agent's user and can read what that
                                                user can
  OSTRO_POOL            default                 pool
  OSTRO_CAPACITY        16                      how many tasks may run at once, at most 1000
  OSTRO_COMMANDS        none                    the programs a command task may run, names or absolute paths
                                                separated by spaces, each as the flow writes it; a relative path is
                                                refused at start. Listing a shell or an interpreter lets a flow run
                                                anything
  OSTRO_CODE            not set                 `yes`: this worker runs the code that flows are published with
                                                (`compile --code`), fetched from the bucket. Whoever may publish and
                                                write in the bucket then runs any Python here as the agent's user, and
                                                a task may find the bucket's keys (see below). Needs OSTRO_S3_*, with
                                                keys that may read code/, and an ostro package that is not older than
                                                published code; start the runner host with libraries only. The code is
                                                kept in code/ of OSTRO_AGENT_DIR, emptied at each start. Without the
                                                setting such a task is not run here, and Python tasks run only from
                                                modules that the runner host was started with
  OSTRO_SECRETS         not set                 where the secrets are that tasks declare. They are read anew for every
                                                attempt, by the flow's namespace, and never stored. Without it no
                                                task that declares a secret is given to this agent: it waits for one
                                                that can read them. A store that cannot be reached is asked again
                                                until OSTRO_ACCEPT_MS is over
                                                `env`: in variables of the agent, OSTRO_SECRET_<NAMESPACE>__<NAME>,
                                                upper case, `-` as `_`. A name that two secrets share is given to
                                                neither once both were asked for; where flows of several teams run,
                                                use another source. Under an init of the same user that was given
                                                them too (`docker run --init`), every task can read all of them in
                                                /proc/1/environ
                                                `file`: in OSTRO_SECRETS_DIR/<namespace>/<name>, as Kubernetes mounts
                                                secrets as a volume; one line end at the end is left out. Every task
                                                of the agent can read the directory, as it is the same user. The
                                                declaration protects against mistakes, not against a hostile task
                                                `exec`: from the program OSTRO_SECRETS_EXEC, which gets
                                                {\"namespace\": ..., \"names\": [...]} on standard input and answers
                                                {\"secrets\": {name: text}}, without the names it does not have. It
                                                has 10 s, and no longer than OSTRO_ACCEPT_MS leaves, and 1 MiB; of the
                                                agent's variables it gets those that tasks get. What it writes to
                                                standard error is dropped. It has answered once it has ended, and
                                                what it leaves running in its process group is killed then
  OSTRO_SECRETS_DIR, OSTRO_SECRETS_EXEC
                        not set                 absolute paths, for `file` and `exec`
  OSTRO_AGAIN_MS        3000                    an unanswered AskStart or renewal is repeated this often
  OSTRO_ACCEPT_MS       8000                    the preparing deadline: a task whose process is not ready this long
                                                after its assignment arrived fails on Start as its own, and one with
                                                no known process, or of published code, is dropped. Keep it below the
                                                core's 10 s
  OSTRO_START_MS        10000                   a prepared task with no Start this long after Accepted is dropped,
                                                and a started one whose record is not written by then too; should
                                                cover a takeover of the control plane plus a reconnect
  OSTRO_RESEND_MS       5000                    a result is sent again this often until it is settled
  OSTRO_LOG_FLUSH_MS    2000                    what a task printed is sent to storage at most this long after, or
                                                five times this long once the task is older than 10 minutes
  OSTRO_KILL_AFTER_MS   10000                   a stopped task is killed this long after the soft signal, at most 10000
  OSTRO_DISK_WAIT_MS    10000                   on SIGTERM, how long the agent waits for its disk writes once its
                                                tasks are gone; past it the disk is taken to hang
  OSTRO_KEEP_LOGS       not set                 `yes`: without object storage too, what each attempt prints goes to a
                                                file of its own, which stays: logs/{run}_{task}_{attempt}_{nonce} in
                                                OSTRO_AGENT_DIR, the four numbers of its token. Nothing bounds the size
                                                or redacts what is in it, and it stays until someone removes it.
                                                Refused with OSTRO_S3_*, under which a log is removed once it is stored
  OSTRO_STOP_WITH_STDIN not set                 `yes`: the end of standard input, or a failure to read it, stops the
                                                agent as SIGTERM does, once it has started. Give it a pipe that is held
                                                open: a terminal is refused, and an input already at its end
                                                (`< /dev/null`, a closed descriptor 0, a container run without `-i`)
                                                stops the agent at once, with status 0. Without this setting standard
                                                input is not read
  OSTRO_LOCAL_STORAGE   not set                 `yes`: without object storage too, tasks may pass values by reference:
                                                they are files in objects/ of OSTRO_AGENT_DIR. For one worker on one
                                                machine: another one that gets the task that reads a value does not
                                                find it. Nothing removes the values. Refused with OSTRO_S3_*
                        These three are `yes` or not set. They are for a program that starts an agent of its own for
                        one run on a developer's machine.
  OSTRO_S3_ENDPOINT, OSTRO_S3_BUCKET, OSTRO_S3_REGION, OSTRO_S3_KEY, OSTRO_S3_SECRET
                        all or none             object storage for values by reference: http://HOST[:PORT] (path
                                                style, no TLS), a bucket with versioning enabled, its region and
                                                keys, which must be allowed to list the bucket (a missing key must
                                                answer 404). What each task prints is kept there too. Without
                                                them, a task with a value by reference is refused as the platform's
                                                failure (but see OSTRO_LOCAL_STORAGE), and what tasks print stays in
                                                the file `processes` of OSTRO_AGENT_DIR (but see OSTRO_KEEP_LOGS). The
                                                settings are not given to tasks
What a task can read: no variable above that holds a key or a token is given to the runner host or to tasks, nor is any
whose name starts with OSTRO_SECRET; every other variable of the agent is. On Linux the agent also keeps its environment
and memory from other processes of its user, unless they may trace any process (CAP_SYS_PTRACE). A process of the same
user that was given these variables too still shows them to a task: the init of a container that started the agent, or
one that `docker exec` or a health check starts there.
Requirements: the agent must be able to read every process in the process table, process 1 included. On Linux,
/proc is mounted without hidepid (or with hidepid=0 or off); a capability to read past hidepid is not supported.
The agent's process group must be in its pid namespace, as it is in a session of its own (setsid). On Linux the soft
limit of open files must cover the capacity: 4 per task plus 72, and 42 more with storage in a bucket. Otherwise it
does not start, as it could never end a task or confirm that its processes are gone.";

/// A kill completes within 30 s of the lease's end: the processes get this long after the soft signal, then are
/// killed, which takes moments. The core suspects an attempt only 60 s after its lease, and its safety rests on that
/// margin covering this kill and clock skew.
const LONGEST_KILL_AFTER: Duration = Duration::from_secs(10);
/// How long a new agent waits for the processes of the one before to end. It ends those it knows of first.
const ORPHANS_END: Duration = Duration::from_secs(60);
/// The preparing deadline, below the core's accept deadline: the core gives an assignment up 10 s after it decided
/// it (before its commit), and the `Accepted` that carries the refusal of a preparation that hangs must arrive before
/// that, so that it spends the task's retry instead of having the attempt assigned again at no cost. If the commit,
/// the assignment and `Accepted` together take longer than the difference, the core gives it up first as before,
/// which is harmless.
const ACCEPT_MS: u64 = 8_000;
/// The wait for `Start` after `Accepted`, and for the record write after it. Not tied to the preparing deadline: a
/// `Start` implies a committed `Running`, which the core holds until the lease and its margin end, so a `Start` this
/// agent drops costs the platform's budget. It should cover a takeover of the control plane plus a reconnect.
const START_MS: u64 = 10_000;
/// A reader of a running task's log sees a line at most about this long after it was printed.
const LOG_FLUSH_MS: u64 = 2_000;
/// How long a runner connection may take to say who it is.
const FIRST_LINE: Duration = Duration::from_secs(10);

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // First of all: until then a process of this user, a task of the agent before this one say, can open what this
    // process was started with and its memory, and what it opened stays readable to it.
    #[cfg(target_os = "linux")]
    rustix::process::set_dumpable_behavior(rustix::process::DumpableBehavior::NotDumpable)
        .map_err(|error| std::io::Error::from_raw_os_error(error.raw_os_error()))
        .context("cannot keep other processes of this user from reading the agent's environment and memory (prctl)")?;
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr).init();
    let command: Vec<String> = std::env::args().skip(1).collect();
    if command.first().is_some_and(|first| first == "-h" || first == "--help") {
        println!("{USAGE}");
        return Ok(());
    }
    let directory = PathBuf::from(std::env::var("OSTRO_AGENT_DIR").context(USAGE)?);
    let local_storage = yes("OSTRO_LOCAL_STORAGE", std::env::var_os("OSTRO_LOCAL_STORAGE").as_deref())?;
    // Before the five are read: one alone says too that a store was meant. An empty one is not set, as there.
    if local_storage && VARIABLES.iter().any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty())) {
        bail!("OSTRO_LOCAL_STORAGE is for an agent without object storage: leave it or OSTRO_S3_* unset");
    }
    let mut settings = Settings {
        name: std::env::var("OSTRO_AGENT").context(USAGE)?,
        pool: text("OSTRO_POOL", "default"),
        capacity: u32::try_from(number("OSTRO_CAPACITY", 16)?)?,
        servers: text("OSTRO_SERVERS", "http://127.0.0.1:7400").split(',').map(str::to_owned).collect(),
        token: OwnToken::from(|name| std::env::var(name).ok()),
        again: millis("OSTRO_AGAIN_MS", 3_000)?,
        accept: millis("OSTRO_ACCEPT_MS", ACCEPT_MS)?,
        start: millis("OSTRO_START_MS", START_MS)?,
        resend: millis("OSTRO_RESEND_MS", 5_000)?,
        grace: millis("OSTRO_KILL_AFTER_MS", 10_000)?,
        disk_wait: millis("OSTRO_DISK_WAIT_MS", 10_000)?,
        log_flush: millis("OSTRO_LOG_FLUSH_MS", LOG_FLUSH_MS)?,
        commands: commands(std::env::var_os("OSTRO_COMMANDS").as_deref())?,
        storage: Storage::from(|name| std::env::var(name).ok())
            .map_err(anyhow::Error::msg)?
            .map(|bucket| Arc::new(Objects::Bucket(bucket))),
        keep_logs: yes("OSTRO_KEEP_LOGS", std::env::var_os("OSTRO_KEEP_LOGS").as_deref())?,
        // Its directory is made once this agent is alone in its own.
        code: None,
        secrets: Store::from(|name| std::env::var_os(name)).map_err(anyhow::Error::msg)?.map(Arc::new),
    };
    let runs_code = yes("OSTRO_CODE", std::env::var_os("OSTRO_CODE").as_deref())?;
    if runs_code && settings.bucket().is_none() {
        bail!("OSTRO_CODE needs the bucket that code is published to: set OSTRO_S3_*");
    }
    let stop_with_stdin = yes("OSTRO_STOP_WITH_STDIN", std::env::var_os("OSTRO_STOP_WITH_STDIN").as_deref())?;
    // Refused rather than ignored: whoever asks for files that stay must not find them removed once they are stored.
    if settings.keep_logs && settings.bucket().is_some() {
        bail!("OSTRO_KEEP_LOGS is for an agent without object storage: leave it or OSTRO_S3_* unset");
    }
    // Read from the background, a terminal gets the whole process suspended (SIGTTIN), and SIGTERM no longer ends it.
    if stop_with_stdin && std::io::stdin().is_terminal() {
        bail!("OSTRO_STOP_WITH_STDIN: standard input is a terminal; give the agent a pipe that is held open instead");
    }
    // The server would refuse every `Up` of such an agent.
    if settings.capacity > MOST_CAPACITY {
        bail!("OSTRO_CAPACITY must not exceed {MOST_CAPACITY}");
    }
    for (variable, value) in [("OSTRO_AGENT", &settings.name), ("OSTRO_POOL", &settings.pool)] {
        if value.is_empty() || value.len() > LONGEST_NAME || value.contains('\0') {
            bail!("{variable} must have 1 to {LONGEST_NAME} bytes and no zero character");
        }
    }
    if settings.grace > LONGEST_KILL_AFTER {
        bail!("OSTRO_KILL_AFTER_MS must not exceed {}", LONGEST_KILL_AFTER.as_millis());
    }
    // Once, for the operator to see what a flow can have this worker run.
    if settings.commands.is_empty() {
        info!("no command task runs here: OSTRO_COMMANDS lists no program");
    } else {
        info!("a command task may run: {}", settings.commands.join(" "));
    }
    if runs_code {
        info!(
            "published code runs here (OSTRO_CODE): whoever may publish and write in the bucket runs any \
             Python as this agent's user"
        );
    }
    match settings.secrets.as_deref() {
        None => info!("no task that declares a secret is run here: OSTRO_SECRETS is not set"),
        Some(secrets) => info!("tasks are given the secrets they declare, {}", secrets.about()),
    }
    if settings.secrets.as_deref().is_some_and(Store::shown_by_parent) {
        warn!(
            "every task can read all secrets of this agent: the process that started it has them in its environment and \
             is of the same user, as the init of `docker run --init` is. Use another source than OSTRO_SECRETS=env, or \
             start the agent without it"
        );
    }
    // Its kills could never be sent or confirmed: it would take work it cannot finish.
    procs::readable().await.context(TABLE_REQUIRED)?;
    procs::can_signal()
        .await
        .context("the agent must be able to signal processes: without it no task could be ended")?;
    let bucket = settings.bucket();
    // Short of descriptors, it cannot read the table or take a task's connection. Checked on Linux only: a Mac is
    // for development, and its default limit of 256 would refuse a capacity above 46.
    if cfg!(target_os = "linux") {
        enough_open_files(getrlimit(Resource::Nofile), settings.capacity, bucket.is_some())?;
    }
    if let Some(storage) = bucket {
        let probe = format!("artifacts/probe-{}", agent::secret()?);
        storage.check(&probe, std::time::SystemTime::now()).await.map_err(anyhow::Error::msg)?;
        if runs_code {
            let probe = ostro_blob::code_key(&format!("probe-{}", agent::secret()?));
            storage.check_code(&probe, std::time::SystemTime::now()).await.map_err(anyhow::Error::msg)?;
        }
    }
    std::fs::create_dir_all(&directory)?;
    let (spool, earlier) = Spool::open(&directory)?;
    // Under the spool's lock: no two agents share the values either.
    if local_storage {
        let objects = Directory::open(&directory).map_err(anyhow::Error::msg)?;
        settings.storage = Some(Arc::new(Objects::Directory(objects)));
    }
    if stop_with_stdin {
        info!("the agent stops when its standard input ends");
    }

    // What the agent before this one started is gone before anything of it is reported.
    let known: Vec<procs::Proc> =
        earlier.running.iter().map(|record| record.process.clone()).chain(earlier.host).collect();
    procs::end(&known, settings.grace).await.context("cannot end the processes of the agent before")?;
    let mut results = earlier.results;
    for record in earlier.running {
        // The agent stopped between keeping the result and dropping the record: the result stands.
        if results.iter().any(|result| result.token.as_ref().map(spool::key) == Some(record.key)) {
            spool.unrecord(record.key);
            continue;
        }
        // The core waits for a lease before it retries an attempt it does not hear of. The task did not end it,
        // so it spends the platform's budget once the core counts causes, and a retry of the task's own before.
        warn!(key = ?record.key, "its agent ended while it ran: reported as failed");
        let reason = "its agent ended while it ran".to_owned();
        let outcome = proto::result::Outcome::Failure(proto::Failure { retry: true, infra: true, reason });
        let result = proto::Result { token: Some(spool::token(record.key)), outcome: Some(outcome) };
        if let Err(error) = spool.finish(&result) {
            warn!(key = ?record.key, "cannot keep the failure on disk, only in memory: {error}");
        }
        results.push(result);
    }
    let processes = OpenOptions::new().create(true).append(true).open(directory.join(PROCESSES))?;
    let waiting_since = Instant::now();
    while processes.try_lock().is_err() {
        orphans_end(waiting_since).await?;
    }
    // In this order: a task's process holds that file until it holds its attempt's log. Also without storage, for the
    // agent before may have had it.
    while spool.log_held()? {
        orphans_end(waiting_since).await?;
    }
    // Kept logs have no cursor either, and are looked for by their names: none of them is moved or removed.
    if !settings.keep_logs {
        spool.put_aside(&earlier.logs)?;
    }
    // Nor does a process of the agent before write into it any more.
    if runs_code {
        let kept = code::emptied(&directory).context("cannot empty the directory for published code")?;
        // The runner host is told the path as text.
        kept.to_str().context("OSTRO_CODE: the path of OSTRO_AGENT_DIR is not UTF-8")?;
        settings.code = Some(kept);
    }

    let (listener, socket) = runner::listen(&directory.join("runner"))?;
    let (events, heard) = mpsc::channel(1024);
    tokio::spawn(runner::serve(listener, events, FIRST_LINE));
    let (stopping, stop) = watch::channel(false);
    let (host_pid, supervised) = watch::channel(None);
    let supervised = (!command.is_empty()).then_some(supervised);
    let grace = settings.grace;
    let host = tokio::spawn(runner::supervise(command, socket, directory, processes, grace, host_pid, stop));
    let mut terminate = signal(SignalKind::terminate())?;
    // Both are heard from here on. While the agent starts, SIGTERM is not caught yet and kills it outright, and the end
    // of standard input is not looked at: the agent starts, then stops.
    let stdin = stop_with_stdin.then(stdin_ended).transpose()?;
    let stop = async move {
        let stdin = async {
            match stdin {
                Some(ended) => drop(ended.await),
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            _ = terminate.recv() => {},
            _ = tokio::signal::ctrl_c() => {},
            () = stdin => info!("standard input ended: stopping as on SIGTERM"),
        }
    };
    info!(agent = settings.name, "started");
    Agent::new(settings, spool, results, earlier.logs, earlier.epoch, supervised)?.run(heard, stop).await;
    // After the tasks: ended first, the host would leave them without a parent, and so their children.
    stopping.send_replace(true);
    host.await?;
    Ok(())
}

/// Resolves once standard input ends or cannot be read. A thread of its own reads it: such a read cannot be cancelled,
/// and one on the runtime's threads would keep the agent from exiting after a signal.
fn stdin_ended() -> std::io::Result<oneshot::Receiver<()>> {
    let (ended, end) = oneshot::channel();
    std::thread::Builder::new().name("stdin".into()).spawn(move || {
        // To its end or its first failure; what it holds meanwhile is dropped.
        drop(std::io::copy(&mut std::io::stdin().lock(), &mut std::io::sink()));
        let _ = ended.send(());
    })?;
    Ok(end)
}

/// Between two looks at whether a process of the agent before is left, for as long as that may take.
async fn orphans_end(waiting_since: Instant) -> anyhow::Result<()> {
    if waiting_since.elapsed() > ORPHANS_END {
        bail!("processes of an earlier agent still run: not safe to start");
    }
    sleep(Duration::from_millis(50)).await;
    Ok(())
}

/// Descriptors for each attempt. Counted from the code, one may hold 3 at once:
/// - the connection of its task process (1), and one more that has not said who it is yet (the agent allows the
///   capacity plus `SILENT_SPARE` of those: the spare is counted once, below);
/// - a request to the store (1), which runs on when the attempt is killed meanwhile.
///
/// A read of the process table takes 2 (`/proc` and one stat file), once for the whole agent, as reads are shared and
/// made one at a time. A signal takes none. So 4 for each attempt leaves room from two attempts up, and for a single
/// one the doubling below does.
///
/// Its log takes none here: the file is open in the task's process only, and the few logs that are read or sent at
/// once are counted below.
const FILES_PER_ATTEMPT: u64 = 4;
/// The agent's own, with room: its standard streams (3), its lock and output files (2, and 2 copies while it starts
/// the runner host), the runner socket (1), the runtime (epoll, its waker, the signal pipe: 4), the leader (2 while
/// it reconnects), the spool's writer (16 files synced at once and a directory: 17), the store's probe (1):
/// 32, doubled.
const FILES_FIXED: u64 = 64;
/// With a bucket only: the connections to it that the agent keeps between two requests, and the logs' part, which is
/// their own connections, used or kept, one file read, written or looked at, since that takes turns on their thread,
/// and a runtime of their own (4). Doubled.
const FILES_STORAGE: u64 = 2 * (ostro_blob::MOST_IDLE as u64 + logs::PLACES as u64 + 1 + 4);
/// The secrets that are read at once have no part of their own: they fit what the doubling of the fixed part leaves.
const _: () = assert!((secrets::READS * secrets::FILES_PER_READ) as u64 <= FILES_FIXED / 2, "too many for secrets");
/// The code that is checked or fetched at once (`OSTRO_CODE`), a descriptor each, has no part of its own: it fits what
/// the doubling above leaves. Nor does it need that: each is started for an attempt that is not forked yet and so holds
/// none of its own.
const _: () = assert!(code::FETCHES as u64 <= FILES_STORAGE / 2, "fetching code may take more files than are counted");
const _: () = assert!(logs::PLACES <= ostro_blob::MOST_IDLE, "the logs would close connections that they need again");

fn open_files_needed(capacity: u32, storage: bool) -> u64 {
    let storage = if storage { FILES_STORAGE } else { 0 };
    FILES_PER_ATTEMPT * u64::from(capacity) + agent::SILENT_SPARE as u64 + FILES_FIXED + storage
}

/// Fails if the soft limit of open files is below what `capacity` needs. The hard one does not count: nothing raises the
/// soft one to it.
fn enough_open_files(limit: Rlimit, capacity: u32, storage: bool) -> anyhow::Result<()> {
    let Some(soft) = limit.current else { return Ok(()) };
    let needed = open_files_needed(capacity, storage);
    if soft < needed {
        bail!(
            "the soft limit of open files is {soft}, below the {needed} that OSTRO_CAPACITY {capacity} needs ({} per \
             task plus {}): raise it (ulimit -n) or lower the capacity",
            FILES_PER_ATTEMPT,
            open_files_needed(0, storage)
        );
    }
    Ok(())
}

/// The programs of `OSTRO_COMMANDS`. A value that is not what the rule says is refused at start, not left to be found
/// out from the tasks that it refuses.
fn commands(value: Option<&OsStr>) -> anyhow::Result<Vec<String>> {
    let value = value.unwrap_or_default().to_str().context("OSTRO_COMMANDS is not UTF-8")?;
    let commands: Vec<String> = value.split_whitespace().map(str::to_owned).collect();
    if let Some(entry) = commands.iter().find(|entry| entry.contains('/') && !entry.starts_with('/')) {
        bail!("OSTRO_COMMANDS: `{entry}` is neither a program's name nor an absolute path");
    }
    Ok(commands)
}

/// A setting that is on when it says `yes` and off when it is unset or empty. Anything else is refused at start: a `1`
/// or a `true` taken for off would be found out only from what does not happen.
fn yes(name: &str, value: Option<&OsStr>) -> anyhow::Result<bool> {
    match value.unwrap_or_default().as_encoded_bytes() {
        b"" => Ok(false),
        b"yes" => Ok(true),
        other => bail!("{name} is `yes` or not set, not `{}`", String::from_utf8_lossy(other)),
    }
}

fn text(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.into())
}

fn number(name: &str, default: u64) -> anyhow::Result<u64> {
    std::env::var(name).map_or(Ok(default), |text| text.parse().with_context(|| name.to_owned()))
}

fn millis(name: &str, default: u64) -> anyhow::Result<Duration> {
    Ok(Duration::from_millis(number(name, default)?))
}

#[cfg(test)]
mod tests {
    /// The core's accept deadline (`ACCEPT_MS` in the core), copied by hand: this crate does not depend on the core.
    const CORE_ACCEPT_MS: u64 = 10_000;

    /// A list that is not what the operator wrote, or not what the rule says, is refused when the agent starts: not
    /// found out from the tasks that it refuses.
    #[test]
    fn the_listed_commands_are_names_or_absolute_paths() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        let listed = |value: &str| super::commands(Some(OsStr::new(value)));
        assert_eq!(listed(" job  /opt/jobs/nightly ").unwrap(), ["job", "/opt/jobs/nightly"]);
        assert!(listed(" ").unwrap().is_empty() && super::commands(None).unwrap().is_empty());
        for (value, wrong) in [("./here", "./here"), ("job bin/x", "bin/x"), ("../x job", "../x")] {
            let said = listed(value).unwrap_err().to_string();
            assert!(said.contains("OSTRO_COMMANDS") && said.contains(&format!("`{wrong}`")), "{said}");
        }
        let said = super::commands(Some(OsStr::from_bytes(b"job \xff"))).unwrap_err().to_string();
        assert!(said.contains("OSTRO_COMMANDS"), "{said}");
    }

    #[test]
    fn a_yes_setting_is_yes_or_not_set() {
        use std::ffi::OsStr;

        let read = |value: Option<&str>| super::yes("OSTRO_KEEP_LOGS", value.map(OsStr::new));
        assert!(read(Some("yes")).unwrap());
        assert!(!read(None).unwrap() && !read(Some("")).unwrap());
        for other in ["no", "1", "true", "YES", "yes "] {
            let said = read(Some(other)).unwrap_err().to_string();
            assert!(said.contains("OSTRO_KEEP_LOGS") && said.contains(&format!("`{other}`")), "{said}");
        }
    }

    /// Only the preparing deadline is pinned: at least a second is left for the commit, the assignment and the
    /// `Accepted` with the refusal.
    #[test]
    fn a_preparation_that_hangs_is_refused_before_the_core_gives_it_up() {
        const { assert!(super::ACCEPT_MS + 1_000 <= CORE_ACCEPT_MS) };
    }

    /// The soft limit, not the hard one, against 4 descriptors per task plus 72, and 42 with storage; the default
    /// capacity fits the common soft limit of 1,024, and what the help says matches the bound.
    #[test]
    fn the_soft_open_file_limit_must_cover_the_capacity() {
        let limit = |current: Option<u64>| super::Rlimit { current, maximum: None };
        assert!(super::enough_open_files(limit(Some(1_048_576)), super::MOST_CAPACITY, true).is_ok());
        assert_eq!((super::open_files_needed(16, false), super::open_files_needed(16, true)), (136, 178));
        assert!(super::enough_open_files(limit(Some(1024)), 16, true).is_ok());
        for (logs, needed) in [(false, 472), (true, 514)] {
            assert!(super::enough_open_files(limit(Some(needed)), 100, logs).is_ok());
            let short = (needed - 1).to_string();
            let refused = super::enough_open_files(limit(Some(needed - 1)), 100, logs).unwrap_err().to_string();
            assert!(
                refused.contains(&short) && refused.contains(&needed.to_string()) && refused.contains("OSTRO_CAPACITY"),
                "{refused}"
            );
        }
        assert!(super::enough_open_files(limit(None), super::MOST_CAPACITY, true).is_ok());
        assert!(
            super::USAGE.contains("4 per task plus 72, and 42 more with storage"),
            "the help does not say the bound"
        );
    }
}
