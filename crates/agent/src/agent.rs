//! One task owns every attempt: it hears the leader and the runner, keeps the timers, and decides. Slow work (ending
//! processes, finding a process, connecting) runs in tasks of its own that report back, so a lease is never held up.
//!
//! An attempt goes Preparing (the runner forks a process and resolves its entrypoint, once the packed code it runs from
//! is there) → Prepared (`Accepted` sent, waiting for `Start`) → Running (user code runs, the lease is renewed) → Dying
//! (its processes are ended) → Finished (the result is in the spool and sent until settled). Discarded attempts and
//! lease self-kills report nothing.
//!
//! Every deadline counts time the machine spent suspended, which the monotonic clock leaves out (see
//! `check_clock`).

use std::cell::Cell;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, PoisonError};
use std::time::{Duration, SystemTime};

use ostro_proto::v2::control_client::ControlClient;
use ostro_proto::v2::{self as proto, FromAgent, ToAgent, from_agent, result::Outcome, to_agent};
use ostro_proto::{MOST_ATTEMPTS, OwnToken};
use serde::{Deserialize, Deserializer};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, MissedTickBehavior, interval, sleep, sleep_until, timeout};
use tokio_stream::wrappers::ReceiverStream;
use tonic::Streaming;
use tonic::transport::Endpoint;
use tracing::{debug, error, info, warn};

use crate::code::{self, Had};
use crate::logs::Logs;
use crate::procs::{self, Proc};
use crate::runner::{self, Conn, Event, FromRunner, Output, PENDING_LINES, ToRunner, Writer, line};
use crate::secrets::{self, Last, Masks, Slot, Store, Texts};
use crate::spool::{self, Cursor, Key, Record, Spool, Write, Written, key};
use crate::storage::{Objects, Place, Storage, Unstored};

// Every fork line of the attempts the agent holds fits what the runner host may leave unread.
const _: () = assert!(PENDING_LINES > MOST_ATTEMPTS);
/// The feature that packed code needs, in the core's word (`ostro_core::ir::CODE`), which a test holds it to.
const CODE: &str = "code";
/// Why a task of packed code is refused where `OSTRO_CODE` is not set. The leader sends none here, as this agent does
/// not say the feature; one from before the features does.
const CODE_NOT_ALLOWED: &str =
    "this worker does not run code that is published: its operator allows it with OSTRO_CODE";
/// The feature that a task with secrets needs, in the core's word (`ostro_core::ir::SECRETS`), and in the runner host's.
const SECRETS: &str = "secrets";
/// Why a task with secrets is refused where `OSTRO_SECRETS` is not set.
const NO_SECRETS: &str = "this worker gives no secrets to tasks: its operator says where they are with OSTRO_SECRETS";
/// Why one is refused on a runner host that would run it without them and say nothing.
const OLDER_HOST: &str = "the ostro package of this worker's runner is from before secrets for tasks, and would run this \
                          one without them";
/// The number of the protocol with the control plane that this agent speaks. Those before it said none.
const PROTOCOL: u32 = 2;
/// One bound on what storage takes to say what all of an answer's outputs hold, checked one after another: the
/// attempt and its slots are held no longer than this past the task's answer.
const BUILD_MAX: Duration = Duration::from_secs(30);
/// Tokens of attempts the agent no longer holds, so that a late `Assign` or `Start` for one is dropped.
const REMEMBERED: usize = 100_000;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const KEEPALIVE: Duration = Duration::from_secs(5);
/// The wait before the next try to connect doubles from this with every failure in a row, up to `RECONNECT_MAX`.
const RECONNECT: Duration = Duration::from_millis(200);
/// Every server refuses during a takeover; a longer wait would hold up new tasks after it by as much.
const RECONNECT_MAX: Duration = Duration::from_secs(1);
/// What the agent may have queued for the leader before it drops a message, which it repeats later anyway.
const QUEUED: usize = 10_000;
/// How often the wall clock is compared with the monotonic one.
const CLOCK_CHECK: Duration = Duration::from_secs(1);
/// What the two clocks may differ by in one check without the difference being taken for a suspend: scheduling
/// delays and the slewing of the wall clock stay far below it.
const JITTER: Duration = Duration::from_millis(250);
/// Why a command task with an image is refused, told as the attempt's failure.
const OWN_IMAGE: &str = "a task with an image of its own needs a container runtime, which this agent has not; leave \
                         `image` out to run the command in the pool's image";
/// Why a command task whose entrypoint is a bare array is refused: the SDK once wrote the command alone, with an image
/// of its own or without.
const OLDER_SDK: &str = "this task was compiled by an older SDK, which did not say where a command runs: compile and \
                         publish its flow again";
/// Why any other entrypoint that no compiler writes is refused.
const UNWRITTEN: &str = "this task's entrypoint is not one that the compiler writes";
/// Runner connections that have not said who they are, beyond one per task the agent may hold.
pub const SILENT_SPARE: usize = 8;
/// How often a spool that refused its latest write is tried again, while the agent takes no work: it would otherwise
/// write nothing, and never learn that the disk has room again.
const PROBE: Duration = Duration::from_secs(5);

pub struct Settings {
    /// Unique to this machine and kept across restarts of the agent on it: the core accepts a result only from the
    /// agent the attempt was assigned to, so a restarted agent needs it to deliver its spool; and a confirmed death
    /// names an identity that never comes back, so a new machine must never reuse a dead one's name.
    pub name: String,
    pub pool: String,
    pub capacity: u32,
    pub servers: Vec<String>,
    /// What it presents to them.
    pub token: OwnToken,
    /// How often an unanswered `AskStart` or renewal is repeated.
    pub again: Duration,
    /// The preparing deadline: an attempt whose identified process is not ready this long after its assignment
    /// arrived fails on `Start`; one with no identified process by then is discarded. Shorter than the core's accept
    /// deadline (see `main.rs`).
    pub accept: Duration,
    /// How long a prepared attempt waits for `Start` after `Accepted` was sent, and how long after that its record
    /// may take to be written once `Start` came. Longer runs are dropped or discarded (see `main.rs`).
    pub start: Duration,
    /// How often a result is sent again until it is settled.
    pub resend: Duration,
    /// How long a task's processes get between the soft signal and the kill.
    pub grace: Duration,
    /// How long a stopping agent waits for the writes it has asked of the disk. Only a hung disk takes this long:
    /// a result not written by then is lost, and the next agent reports its attempt failed.
    pub disk_wait: Duration,
    /// Where outputs by reference go. Without it, an attempt that has such an output, or an input by reference, is
    /// refused. Logs go to a bucket only: without one, what tasks print stays in one file of this machine, unless
    /// `keep_logs`.
    pub storage: Option<Arc<Objects>>,
    /// Without a bucket, each attempt still has a file of its own for what it prints, and the file stays.
    pub keep_logs: bool,
    /// How long what a task printed may wait to be sent to storage.
    pub log_flush: Duration,
    /// The programs a command task may run, each matched as written. Empty: no command task runs.
    pub commands: Vec<String>,
    /// Where the packed code of flows is kept, if this agent runs any: whoever may publish then has it run any Python
    /// as this agent's user. Only with a bucket.
    pub code: Option<PathBuf>,
    /// Where the secrets that tasks declare are read.
    pub secrets: Option<Arc<Store>>,
}

impl Settings {
    /// The object storage, if that is what `storage` is: the only one that logs are sent to, that has to be probed and
    /// that takes connections.
    pub fn bucket(&self) -> Option<&Storage> {
        match self.storage.as_deref() {
            Some(Objects::Bucket(storage)) => Some(storage),
            Some(Objects::Directory(_)) | None => None,
        }
    }
}

/// A command task's entrypoint, as the compiler writes it. An unknown or repeated key is refused, so that what is
/// checked here is what the runner runs.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CommandEntrypoint {
    /// Left out to run in the pool's image. One that is written is text: a null one is not what the compiler writes.
    #[serde(default, deserialize_with = "written")]
    image: Option<String>,
    command: Vec<String>,
}

fn written<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    String::deserialize(deserializer).map(Some)
}

/// Why the command of `entrypoint` is not run here, if it is not.
fn command_refused(entrypoint: &str, listed: &[String]) -> Option<String> {
    if entrypoint.starts_with('[') {
        return Some(OLDER_SDK.into());
    }
    // The runner goes by the first character, so it must be the object's.
    let object = Some(entrypoint).filter(|text| text.starts_with('{'));
    let Some(parsed) = object.and_then(|text| serde_json::from_str::<CommandEntrypoint>(text).ok()) else {
        return Some(UNWRITTEN.into());
    };
    match (parsed.command.first(), parsed.image) {
        (None, _) => Some(UNWRITTEN.into()),
        (Some(_), Some(_)) => Some(OWN_IMAGE.into()),
        (Some(program), None) => (!listed.contains(program)).then(|| {
            // The word is the flow's, and may be nearly as long as a flow may be.
            let program = &program[..program.floor_char_boundary(200)];
            format!(
                "this worker does not run the program `{program}`: its operator lists the programs a task may run in \
                 OSTRO_COMMANDS"
            )
        }),
    }
}

/// The digest of the packed code that a Python task of a version with `image` runs from. `None` for any other image,
/// also the empty one of a leader that does not send it: the task then runs from what the runner host loaded.
fn packed(image: &str, allowed: bool) -> Result<Option<&str>, String> {
    if !image.starts_with("code:") {
        return Ok(None);
    }
    let Some(digest) = ostro_blob::code_digest(image) else {
        // The word is the flow's, and may be nearly as long as a flow may be.
        let image = &image[..image.floor_char_boundary(200)];
        return Err(format!(
            "this flow's image, {image:?}, names no code: it is not `code:sha256:` and 64 lower-case hex digits"
        ));
    };
    if allowed { Ok(Some(digest)) } else { Err(CODE_NOT_ALLOWED.into()) }
}

struct Refusal {
    reason: String,
    retry: bool,
    /// Not the task's doing: the agent could not prepare it.
    infra: bool,
}

impl Refusal {
    /// For what the attempt's own process did.
    fn of_task(reason: String) -> Self {
        Self { reason, retry: true, infra: false }
    }
}

/// Dropped, as with its stage, it ends the reading.
struct Reading {
    _held: oneshot::Sender<()>,
    last: Arc<Last>,
}

enum Stage {
    Preparing {
        since: Instant,
        /// The fork was asked of a runner host.
        forked: bool,
        /// The pid the host gave, while it is being identified.
        child: Option<u32>,
        process: Option<Proc>,
        writer: Option<Writer>,
        /// `Err`: refused, it fails on `Start`. Held here until its process is known, or known to be unknowable.
        ready: Option<Result<(), Refusal>>,
        /// The secrets it declares are being read.
        reading: Option<Reading>,
    },
    /// `asked` is when `Accepted` or the latest `AskStart` was sent. `refusal`: it fails on `Start`.
    Prepared {
        accepted: Instant,
        asked: Instant,
        process: Option<Proc>,
        writer: Option<Writer>,
        refusal: Option<Refusal>,
    },
    /// The lease runs to `ends`. `asked` is when the latest renewal was sent, `credited` when the newest one that
    /// was acknowledged was. The start line goes to the task once the attempt is `recorded` on disk. `answered`: the
    /// task answered with an output in storage, and the agent asks storage about it; the lease is still renewed.
    Running {
        process: Proc,
        writer: Writer,
        started: Instant,
        ends: Instant,
        credited: Instant,
        asked: Instant,
        recorded: bool,
        answered: bool,
    },
    /// Its processes are being ended; `report` is written once none is left, and sent once it is written.
    Dying { report: Option<Outcome> },
    /// The result is in the spool, or the disk refused it. `order` ranks it among results by when it was finished.
    Finished { sent: Instant, order: u64, result: proto::Result },
}

struct Attempt {
    token: proto::Token,
    /// A secret: whoever presents it in `hello` gets the attempt's inputs and answers for it. Never logged.
    id: String,
    entrypoint: String,
    /// The file its process is to write to; without one it writes where the runner host does.
    log: Option<String>,
    /// The digest of the packed code it runs from, for whose file it waits before it is forked.
    code: Option<String>,
    lease: Duration,
    timeout: Option<Duration>,
    /// What its process is told once it starts, its secrets among it: in memory only, and gone with the attempt.
    start: Option<ToRunner>,
    /// The names of the secrets it declares.
    secrets: Vec<String>,
    /// Set once it has them.
    masks: Slot,
    values: Values,
    stage: Stage,
}

/// What the attempt may ask URLs for, and what it must answer.
#[derive(Default)]
struct Values {
    place: Place,
    outputs: Vec<proto::Declared>,
    /// Its inputs by reference, by name.
    refs: Vec<(String, proto::Ref)>,
}

/// An output the task answered, as the agent reports it or once storage has said what is there.
enum Answer {
    Inline(proto::Data),
    Stored { name: String, key: String, schema: String },
}

enum Role {
    /// Has not said who it is.
    New(Writer),
    Host,
    Task(Key),
}

impl Attempt {
    /// One of which only its token and its stage are known.
    fn of(token: proto::Token, stage: Stage) -> Self {
        Self {
            token,
            id: String::new(),
            entrypoint: String::new(),
            log: None,
            code: None,
            lease: Duration::ZERO,
            timeout: None,
            start: None,
            secrets: Vec::new(),
            masks: Slot::default(),
            values: Values::default(),
            stage,
        }
    }

    /// It declares secrets and does not have them yet.
    fn lacks_secrets(&self) -> bool {
        !self.secrets.is_empty() && self.masks.get().is_none()
    }

    /// What may be told of it: a text of the task, or one that quotes it.
    fn hide(&self, text: String) -> String {
        match self.masks.get() {
            Some(masks) => masks.hide_text(&text),
            None => text,
        }
    }

    /// The digest whose file it waits for.
    fn waits_for(&self) -> Option<&str> {
        self.code.as_deref().filter(|_| matches!(self.stage, Stage::Preparing { forked: false, .. }))
    }

    /// Asks the runner host for its process, once. `code` is the file it runs from, if it is not the host's modules.
    fn fork(&mut self, host: &Writer, code: Option<&Path>) {
        if let Stage::Preparing { forked: forked @ false, .. } = &mut self.stage {
            let (id, entrypoint) = (self.id.clone(), self.entrypoint.clone());
            let fork = ToRunner::Fork { id, entrypoint, log: self.log.clone(), code: code.map(Path::to_owned) };
            *forked = host.try_send(line(&fork)).is_ok();
        }
    }
}

type Attached = (mpsc::Sender<FromAgent>, Streaming<ToAgent>);

pub struct Agent {
    settings: Settings,
    /// Spool writes, done in order on a thread of their own.
    disk: mpsc::UnboundedSender<Write>,
    written: mpsc::UnboundedReceiver<Written>,
    writing: Option<std::thread::JoinHandle<()>>,
    /// With storage.
    logs: Option<Logs>,
    /// With `keep_logs`: where each attempt's file is made and left.
    kept: Option<PathBuf>,
    /// Time the monotonic clock left out, such as a suspend. Only grows; added to every instant the agent takes.
    lost: Cell<Duration>,
    /// The wall clock, replaceable in tests.
    wall: Box<dyn Fn() -> SystemTime + Send>,
    /// Both clocks at the latest check.
    checked: Cell<(SystemTime, Instant)>,
    attempts: HashMap<Key, Attempt>,
    gone: BTreeSet<Key>,
    epoch: i64,
    renewals: u64,
    /// Renewals not acknowledged yet: the attempt and when the renewal was sent.
    unanswered: HashMap<u64, (Key, Instant)>,
    outbound: Option<mpsc::Sender<FromAgent>>,
    host: Option<(Conn, Writer)>,
    /// Results finished so far, to order them.
    finishes: u64,
    /// The pid of the runner host the agent started, when it starts one: only that process may be the host.
    supervised: Option<watch::Receiver<Option<u32>>>,
    /// Without a supervised host, the first one to connect is the only one.
    had_host: Option<u32>,
    conns: HashMap<Conn, (Role, Option<u32>)>,
    /// Ending processes; the key when a report waits for it.
    ending: JoinSet<Option<Key>>,
    /// The pid a runner host gave, looked up; an error is not "gone".
    identifying: JoinSet<(Key, std::io::Result<Option<Proc>>)>,
    /// What storage said of an answer's outputs, as the outcome to report.
    storing: JoinSet<(Key, Outcome)>,
    /// The code of these digests is being checked or fetched, each by one task: attempts of one version share it.
    fetching: HashSet<String>,
    fetches: JoinSet<(String, Had)>,
    /// The secrets of one attempt each; `None` if they are not wanted any more.
    readings: JoinSet<(Key, Option<Result<Texts, String>>)>,
    /// The runner host that connected last knows of secrets. Kept while there is none: what it prepared may start.
    host_knows_secrets: bool,
    /// The spool's writer ended: nothing can be recorded any more.
    writer_gone: bool,
    /// The spool refused its latest write: until one succeeds the agent takes no assignment, and at this instant it
    /// tries a write of its own.
    probe: Option<Instant>,
    /// The capacity and the features that the latest `Up` on this stream told.
    told: (u32, Vec<String>),
}

fn finished(stage: &Stage) -> bool {
    matches!(stage, Stage::Finished { .. })
}

fn ms(value: i64) -> Duration {
    Duration::from_millis(u64::try_from(value).unwrap_or(0))
}

/// `infra`: the agent fails the attempt for a reason that is not the task's. The core then spends the platform's
/// budget, not the task's retries. A task process ending by itself is always the task's doing: otherwise user code
/// could pick its budget by exiting.
fn failure(retry: bool, infra: bool, reason: impl Into<String>) -> Outcome {
    Outcome::Failure(proto::Failure { retry, infra, reason: reason.into() })
}

impl Agent {
    pub fn new(
        settings: Settings,
        spool: Spool,
        results: Vec<proto::Result>,
        logs: Vec<Cursor>,
        epoch: i64,
        supervised: Option<watch::Receiver<Option<u32>>>,
    ) -> std::io::Result<Self> {
        let now = Instant::now();
        // In the order of their tokens, which is about that of their runs: their own order is not kept on disk.
        let finished = results.into_iter().filter_map(|result| Some((result.token?, result))).zip(0..);
        let finished = finished.map(|((token, result), order)| {
            let stage = Stage::Finished { sent: now, order, result };
            (key(&token), Attempt::of(token, stage))
        });
        let attempts: HashMap<Key, Attempt> = finished.collect();
        let finishes = u64::try_from(attempts.len()).unwrap_or(u64::MAX);
        let directory = spool.logs().to_owned();
        let disk = spool::writer(spool)?;
        let logs = match settings.bucket() {
            Some(storage) => Some(Logs::start(&directory, storage, settings.log_flush, logs)?),
            None if logs.is_empty() => None,
            None => {
                warn!(logs = logs.len(), "an earlier agent left logs, which this one has no storage to send to");
                None
            }
        };
        // Absolute: the runner host need not stay in the directory it was started in.
        let kept = settings.keep_logs.then(|| std::path::absolute(&directory)).transpose()?;
        if let Some(kept) = &kept {
            info!("what each attempt prints is kept in a file of its own in {}", kept.display());
        }
        let told = (settings.capacity, vec![]);
        Ok(Self {
            settings,
            disk: disk.writes,
            written: disk.written,
            writing: Some(disk.thread),
            logs,
            kept,
            lost: Cell::new(Duration::ZERO),
            wall: Box::new(SystemTime::now),
            checked: Cell::new((SystemTime::now(), now)),
            attempts,
            gone: BTreeSet::new(),
            epoch,
            renewals: 0,
            unanswered: HashMap::new(),
            outbound: None,
            host: None,
            finishes,
            supervised,
            had_host: None,
            conns: HashMap::new(),
            ending: JoinSet::new(),
            identifying: JoinSet::new(),
            storing: JoinSet::new(),
            fetching: HashSet::new(),
            fetches: JoinSet::new(),
            readings: JoinSet::new(),
            host_knows_secrets: false,
            writer_gone: false,
            probe: None,
            told,
        })
    }

    /// The monotonic clock, plus the time it left out. Every decision that reads a deadline takes the time here, so
    /// the first one after a wake already counts the sleep.
    fn now(&self) -> Instant {
        self.check_clock() + self.lost.get()
    }

    /// When the timer must fire for one of the agent's instants.
    fn real(&self, instant: Instant) -> Instant {
        instant.checked_sub(self.lost.get()).unwrap_or_else(Instant::now)
    }

    /// The monotonic clock stops while the machine is suspended, and the core's does not: what the wall clock
    /// counted beyond it is added to every deadline. A forward step of the wall clock (a correction, or somebody
    /// setting it) is taken the same way and only makes the agent kill early, which is safe; a backward step is
    /// ignored.
    fn check_clock(&self) -> Instant {
        let (wall, mono) = ((self.wall)(), Instant::now());
        let (checked_wall, checked_mono) = self.checked.get();
        let walked = wall.duration_since(checked_wall).unwrap_or_default();
        let counted = mono.saturating_duration_since(checked_mono);
        if let Some(excess) = walked.checked_sub(counted).filter(|excess| *excess > JITTER) {
            warn!(seconds = excess.as_secs_f64(), "the machine was suspended, or its clock stepped: counted as passed");
            self.lost.set(self.lost.get() + excess);
        }
        self.checked.set((wall, mono));
        mono
    }

    /// Once the writer has ended, a write is refused here: a start is then never recorded, so it fails, and a
    /// result is sent from memory, as when the disk refuses it.
    fn write(&mut self, write: Write) {
        let Err(mpsc::error::SendError(write)) = self.disk.send(write) else { return };
        self.writer_ended();
        match write {
            Write::Record(record) => self.wrote(Written::Recorded(record.key, Err("the spool's writer ended".into()))),
            Write::Finish(result) => self.wrote(Written::Finished(result, false)),
            Write::Unrecord(_) | Write::Forget(_) | Write::Epoch(_) => {}
        }
    }

    fn writer_ended(&mut self) {
        if !self.writer_gone {
            self.writer_gone = true;
            error!("the spool's writer ended: this agent takes no more assignments, as it cannot record a start");
        }
    }

    /// How the spool's latest write went. While the last one failed (a full disk, a directory that cannot be synced),
    /// a start could not be recorded either: the agent takes no assignment and tries a write every `PROBE`.
    fn disk(&mut self, written: bool) {
        match (written, self.probe) {
            (true, Some(_)) => {
                info!("the spool takes writes again: this agent takes assignments again");
                self.probe = None;
            }
            (false, None) => {
                error!("the spool refused a write: this agent takes no assignment until one succeeds");
                self.probe = Some(self.now() + PROBE);
            }
            _ => {}
        }
    }

    /// Its capacity, or none while it cannot run work: its spool's writer ended or refuses writes, or no runner host
    /// is connected to start a task. Such an agent drops or fails what it gets, so it stays the least loaded, which
    /// is the agent the core gives work to first.
    fn room(&self) -> u32 {
        if self.writer_gone || self.probe.is_some() || self.host.is_none() { 0 } else { self.settings.capacity }
    }

    /// Sends an `Up` when its room or what it can do differs from what the latest one on this stream told: the core takes
    /// both of a later `Up` in place of the earlier ones. Nothing while they stay as told.
    fn tell_room(&mut self) {
        let now = (self.room(), self.features());
        let Some(outbound) = self.outbound.as_ref().filter(|_| now != self.told) else { return };
        // A full queue drops it: the next turn tries again.
        if outbound.try_send(FromAgent { message: Some(from_agent::Message::Up(self.up())) }).is_ok() {
            info!(capacity = now.0, features = now.1.join(" "), "told the leader its room");
            self.told = now;
        }
    }

    /// Until `stop`; then ends every process it started and returns once they are gone.
    pub async fn run(mut self, mut events: mpsc::Receiver<Event>, stop: impl Future<Output = ()>) {
        tokio::pin!(stop);
        let mut inbound: Option<Streaming<ToAgent>> = None;
        let mut connecting: Option<JoinHandle<Result<Attached, Option<String>>>> = None;
        let (mut server, mut redirect, mut failures) = (0usize, None::<String>, 0u32);
        let mut retry_at = self.now();
        let mut clock = interval(CLOCK_CHECK);
        clock.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            if inbound.is_none() && connecting.is_none() && self.now() >= retry_at {
                let servers = &self.settings.servers;
                let address = redirect.take().or_else(|| servers.get(server % servers.len().max(1)).cloned());
                connecting = Some(self.connect(address.unwrap_or_default()));
            }
            let reconnect = (inbound.is_none() && connecting.is_none()).then_some(retry_at);
            let wake = self.next_due().into_iter().chain(reconnect).min();
            let wake = wake.map(|wake| self.real(wake));
            tokio::select! {
                () = &mut stop => break,
                // A timer fires late after a suspend: this wakes the loop in time for `now` to see it.
                _ = clock.tick() => {}
                message = receive(&mut inbound) => match message {
                    Some(message) => self.heard(message),
                    None => {
                        info!("the leader's stream ended, looking for the leader");
                        (inbound, self.outbound, retry_at) = (None, None, self.now() + RECONNECT);
                    }
                },
                attached = attached(&mut connecting) => {
                    connecting = None;
                    match attached {
                        Ok((outbound, stream)) => {
                            (inbound, self.outbound, failures) = (Some(stream), Some(outbound), 0);
                            self.connected();
                        }
                        Err(leader) => {
                            failures = failures.saturating_add(1);
                            match leader {
                                Some(leader) => redirect = Some(leader),
                                None => server = server.wrapping_add(1),
                            }
                            retry_at = self.now() + backoff(failures);
                        }
                    }
                }
                Some(event) = events.recv() => self.runner(event),
                Some(ended) = self.ending.join_next() => {
                    if let Ok(Some(key)) = ended {
                        self.dead(key);
                    }
                }
                Some(found) = self.identifying.join_next() => {
                    if let Ok((key, process)) = found {
                        self.identified(key, process);
                    }
                }
                Some(built) = self.storing.join_next() => {
                    if let Ok((key, outcome)) = built {
                        self.stored(key, outcome);
                    }
                }
                Some(had) = self.fetches.join_next() => {
                    if let Ok((digest, had)) = had {
                        self.fetched(&digest, &had);
                    }
                }
                Some(read) = self.readings.join_next() => {
                    if let Ok((key, Some(read))) = read {
                        self.read(key, read);
                    }
                }
                done = self.written.recv(), if !self.writer_gone => match done {
                    Some(done) => self.wrote(done),
                    None => self.writer_ended(),
                },
                () = wait(wake) => {}
            }
            self.tick(self.now());
            self.tell_room();
        }
        // What the runner said before the stop is heard: a result already read is not lost.
        while let Ok(event) = events.try_recv() {
            self.runner(event);
        }
        self.shutdown().await;
    }

    fn connect(&mut self, address: String) -> JoinHandle<Result<Attached, Option<String>>> {
        let up = self.up();
        self.told = (up.capacity, up.features.clone());
        let token = self.settings.token.clone();
        tokio::spawn(async move {
            let (outbound, messages) = mpsc::channel(QUEUED);
            drop(outbound.try_send(FromAgent { message: Some(from_agent::Message::Up(up)) }));
            let attach = async {
                let endpoint = Endpoint::from_shared(address.clone())
                    .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?
                    .connect_timeout(CONNECT_TIMEOUT)
                    .http2_keep_alive_interval(KEEPALIVE)
                    .keep_alive_timeout(KEEPALIVE)
                    .keep_alive_while_idle(true);
                let channel =
                    endpoint.connect().await.map_err(|error| tonic::Status::unavailable(error.to_string()))?;
                let client =
                    ControlClient::with_interceptor(channel, token.bearer().map_err(tonic::Status::unauthenticated)?);
                let mut client = client.max_decoding_message_size(ostro_proto::MAX_MESSAGE_BYTES);
                Ok::<_, tonic::Status>(client.attach(ReceiverStream::new(messages)).await?.into_inner())
            };
            match timeout(CONNECT_TIMEOUT, attach).await {
                Ok(Ok(inbound)) => {
                    info!(address, "attached");
                    Ok((outbound, inbound))
                }
                Ok(Err(status)) if ostro_proto::is_standby(&status) => {
                    let leader = status.metadata().get(ostro_proto::LEADER).and_then(|value| value.to_str().ok());
                    debug!(address, leader, "a standby refused");
                    Err(leader.map(str::to_owned))
                }
                Ok(Err(status)) => {
                    warn!(address, "cannot attach: {status}");
                    Err(None)
                }
                Err(_) => {
                    warn!(address, "cannot attach: no answer in time");
                    Err(None)
                }
            }
        })
    }

    /// Every attempt it holds, with the phase that matches what it has said about it.
    fn up(&self) -> proto::Up {
        let phase = |stage: &Stage| match stage {
            Stage::Preparing { .. } | Stage::Prepared { .. } => proto::Phase::Prepared,
            // Also while its record is still being written: it may start once it is, so the core must keep its slot
            // and give out no other attempt meanwhile.
            Stage::Running { .. } | Stage::Dying { .. } => proto::Phase::Running,
            Stage::Finished { .. } => proto::Phase::Finished,
        };
        let delivered = self.delivered();
        let unfinished = self.attempts.len() - self.attempts.values().filter(|a| finished(&a.stage)).count();
        if unfinished > MOST_ATTEMPTS {
            error!(unfinished, "more unfinished attempts than an Up may list: the server will refuse this agent");
        }
        let attempts = self
            .attempts
            .iter()
            .filter(|(key, attempt)| !finished(&attempt.stage) || delivered.contains(*key))
            .map(|(_, attempt)| proto::Attempt { token: Some(attempt.token), phase: phase(&attempt.stage).into() })
            .collect();
        let settings = &self.settings;
        proto::Up {
            agent: settings.name.clone(),
            pool: settings.pool.clone(),
            capacity: self.room(),
            attempts,
            protocol: PROTOCOL,
            features: self.features(),
        }
    }

    /// What it can do beyond what every agent can, as its operator allowed it. The runner host has to know secrets too.
    fn features(&self) -> Vec<String> {
        let code = self.settings.code.is_some().then_some(CODE);
        let secrets = (self.settings.secrets.is_some() && self.host_knows_secrets).then_some(SECRETS);
        code.into_iter().chain(secrets).map(str::to_owned).collect()
    }

    /// The results that are announced and sent: the oldest that fit in an `Up` next to every attempt that is not
    /// finished. The others wait until enough of these are settled.
    fn delivered(&self) -> HashSet<Key> {
        let unfinished = self.attempts.values().filter(|a| !finished(&a.stage)).count();
        let mut finished: Vec<(u64, Key)> = self
            .attempts
            .iter()
            .filter_map(|(key, attempt)| match attempt.stage {
                Stage::Finished { order, .. } => Some((order, *key)),
                _ => None,
            })
            .collect();
        finished.sort_unstable();
        finished.into_iter().take(MOST_ATTEMPTS.saturating_sub(unfinished)).map(|(_, key)| key).collect()
    }

    /// Never waits. What a full or broken connection loses is repeated later.
    fn say(&self, message: from_agent::Message) {
        if let Some(outbound) = &self.outbound {
            drop(outbound.try_send(FromAgent { message: Some(message) }));
        }
    }

    /// What the last leader may not have heard: prepared attempts ask for `Start` (the core starts or abandons
    /// them), results go again, and leases are renewed at once.
    fn connected(&mut self) {
        let now = self.now();
        let delivered = self.delivered();
        let keys: Vec<Key> = self.attempts.keys().copied().collect();
        for key in keys {
            let Some(attempt) = self.attempts.get_mut(&key) else { continue };
            match &mut attempt.stage {
                Stage::Prepared { asked, .. } => {
                    *asked = now;
                    let token = attempt.token;
                    self.say(from_agent::Message::AskStart(token));
                }
                Stage::Finished { .. } => self.resend(key, now, &delivered),
                Stage::Running { recorded: true, .. } => self.renew(key, now),
                _ => {}
            }
        }
    }

    fn heard(&mut self, message: ToAgent) {
        if message.epoch < self.epoch {
            debug!(epoch = message.epoch, newest = self.epoch, "dropped a message of a deposed leader");
            return;
        }
        if message.epoch > self.epoch {
            self.epoch = message.epoch;
            self.write(Write::Epoch(message.epoch));
        }
        match message.message {
            Some(to_agent::Message::Assign(assign)) => self.assign(assign),
            Some(to_agent::Message::Start(token)) => self.start(key(&token)),
            Some(to_agent::Message::Abandon(token)) => self.abandon(key(&token)),
            Some(to_agent::Message::Renewed(renewed)) => self.renewed(&renewed),
            Some(to_agent::Message::Kill(token)) => self.kill(key(&token)),
            Some(to_agent::Message::Settled(token)) => self.settled(key(&token)),
            None => warn!("a message of a kind this version does not know"),
        }
    }

    fn assign(&mut self, assign: proto::Assign) {
        let Some(token) = assign.token else { return };
        let key = key(&token);
        if let Some(attempt) = self.attempts.get(&key) {
            // Its `Accepted` may have been lost.
            if matches!(attempt.stage, Stage::Prepared { .. }) {
                self.say(from_agent::Message::Accepted(token));
            }
            return;
        }
        if self.gone.contains(&key) {
            return;
        }
        // Its start could not be recorded, so it would fail as the platform's. Left unaccepted, it is given up by the
        // core at no cost, and given to an agent with room: this one has told it has none.
        if self.writer_gone || self.probe.is_some() {
            warn!(?key, "ignored an assignment: the spool cannot record a start");
            return;
        }
        let work = assign.work.unwrap_or_default();
        let now = self.now();
        let refusal = |reason: String, retry, infra| Refusal { reason, retry, infra };
        let values = values(&token, &work);
        // It follows from the assignment alone, so no task can steer it, and another agent may have storage.
        let unstorable =
            self.settings.storage.is_none() && (values.outputs.iter().any(|o| !o.inline) || !values.refs.is_empty());
        // A command task goes to the runner as a Python one does, and the runner tells them apart by the entrypoint.
        let (denied, code) = match work.kind() {
            proto::Kind::Container => {
                let denied = command_refused(&work.entrypoint, &self.settings.commands);
                (denied.map(|reason| refusal(reason, false, false)), None)
            }
            // What a runner takes for a command (`[`: the one before this). A Python task's names its function.
            proto::Kind::Python if work.entrypoint.starts_with(['{', '[']) => {
                (Some(refusal(UNWRITTEN.into(), false, false)), None)
            }
            // The run's author did nothing wrong, and another worker may run it.
            proto::Kind::Python => match packed(&work.image, self.settings.code.is_some()) {
                Ok(digest) => (None, digest.map(str::to_owned)),
                Err(reason) => (Some(refusal(reason, true, true)), None),
            },
            _ => (None, None),
        };
        // Another worker may have a store, and the names are the flow's.
        let denied = denied.or_else(|| match (&self.settings.secrets, work.secrets.is_empty()) {
            (_, true) => None,
            (None, false) => Some(refusal(NO_SECRETS.into(), true, true)),
            (Some(_), false) => {
                secrets::unfit(&work.namespace, &work.secrets).map(|reason| refusal(reason, false, false))
            }
        });
        let (id, start, refusal) = match (work.kind(), secret()) {
            (proto::Kind::Python | proto::Kind::Container, _) if denied.is_some() => (String::new(), None, denied),
            (proto::Kind::Python | proto::Kind::Container, Ok(id)) if unstorable => {
                (id, None, Some(refusal("this agent has no object storage".into(), true, true)))
            }
            (proto::Kind::Python | proto::Kind::Container, Ok(id)) => match start_line(&work) {
                Ok(start) => (id, Some(start), None),
                Err(reason) => (id, None, Some(refusal(reason, false, false))),
            },
            (proto::Kind::Python | proto::Kind::Container, Err(error)) => {
                (String::new(), None, Some(refusal(format!("no random id for it: {error}"), true, true)))
            }
            (kind, _) => {
                let reason = format!("tasks of kind {kind:?} are not run by this agent");
                (String::new(), None, Some(refusal(reason, false, false)))
            }
        };
        let stage = if refusal.is_some() {
            self.say(from_agent::Message::Accepted(token));
            Stage::Prepared { accepted: now, asked: now, process: None, writer: None, refusal }
        } else {
            Stage::Preparing {
                since: now,
                forked: false,
                child: None,
                process: None,
                writer: None,
                ready: None,
                reading: None,
            }
        };
        let (lease, timeout) = (ms(work.lease_ms), work.timeout_ms.map(ms));
        let (entrypoint, secrets, masks) = (work.entrypoint, work.secrets, Slot::default());
        // One that is refused has no process, so nothing to print.
        let logs = self.logs.as_ref().filter(|_| matches!(stage, Stage::Preparing { .. }));
        let log = logs.and_then(|logs| {
            let masks = (!secrets.is_empty()).then(|| masks.clone());
            logs.begin(token.task, values.place.clone(), masks)
        });
        // Named as one that is shipped, with no cursor beside it: nothing is ever to be sent of it.
        let log = log.or_else(|| {
            let kept = self.kept.as_ref()?;
            let cursor = Cursor { task: token.task, place: values.place.clone(), ..Cursor::default() };
            kept.join(cursor.name()).to_str().map(str::to_owned)
        });
        let attempt =
            Attempt { token, id, entrypoint, log, code, lease, timeout, start, secrets, masks, values, stage };
        self.attempts.insert(key, attempt);
        self.read_secrets(key);
        self.fork_waiting();
    }

    /// Reads the secrets that an attempt declares, beside the rest of its preparation: for it alone, each time anew.
    fn read_secrets(&mut self, key: Key) {
        let (Some(store), Some(attempt)) = (self.settings.secrets.clone(), self.attempts.get_mut(&key)) else { return };
        let Stage::Preparing { reading, .. } = &mut attempt.stage else { return };
        if attempt.secrets.is_empty() {
            return;
        }
        let (held, cancelled) = oneshot::channel();
        let last = Arc::<Last>::default();
        *reading = Some(Reading { _held: held, last: last.clone() });
        let (namespace, names) = (attempt.values.place.namespace.clone(), attempt.secrets.clone());
        self.readings.spawn(async move { (key, store.read(&namespace, &names, cancelled, &last).await) });
    }

    /// The store has answered for an attempt: it has its secrets, or is refused and fails on `Start`.
    fn read(&mut self, key: Key, read: Result<Texts, String>) {
        let Some(attempt) = self.attempts.get_mut(&key) else { return };
        // A refusal of its own, which waits for its process, stays.
        if !matches!(attempt.stage, Stage::Preparing { ready: None | Some(Ok(())), .. }) {
            return;
        }
        let texts = match read {
            Ok(texts) => texts,
            Err(reason) => {
                warn!(?key, "the attempt fails: {reason}");
                return self.deny(key, Refusal { reason, retry: false, infra: false });
            }
        };
        let (masks, short) = Masks::new(&texts);
        if let Some(store) = &self.settings.secrets {
            store.warn_of_short(&attempt.values.place.namespace, &short);
        }
        // Before the values are given to anybody: from here on all that is told of the attempt goes through them.
        drop(attempt.masks.set(masks));
        if let Some(ToRunner::Start { secrets, .. }) = &mut attempt.start {
            *secrets = texts;
        }
        self.prepared(key);
    }

    /// Has a preparing attempt fail on `Start` for what is not its process's doing. That process, once one was asked
    /// for, is waited for first as in `refuse`, so that it is ended before anything is told.
    fn deny(&mut self, key: Key, refusal: Refusal) {
        let Some(Attempt { stage: Stage::Preparing { ready, forked, .. }, .. }) = self.attempts.get_mut(&key) else {
            return;
        };
        *ready = Some(Err(refusal));
        if *forked { self.prepared(key) } else { self.accept(key) }
    }

    /// Asks the runner host for the processes of attempts that wait for one. Those of packed code wait for its file
    /// first, which is looked at here, for all that wait now, and forked with as soon as it is there (see `fetched`).
    fn fork_waiting(&mut self) {
        let at = (self.wall)();
        if self.host.is_some() && !self.host_knows_secrets {
            let waits = |attempt: &Attempt| matches!(attempt.stage, Stage::Preparing { forked: false, .. });
            let all = self.attempts.iter().filter(|(_, attempt)| !attempt.secrets.is_empty() && waits(attempt));
            for key in all.map(|(key, _)| *key).collect::<Vec<_>>() {
                self.deny(key, Refusal { reason: OLDER_HOST.into(), retry: true, infra: true });
            }
        }
        let Some((_, host)) = &self.host else { return };
        for attempt in self.attempts.values_mut() {
            if attempt.code.is_none() {
                attempt.fork(host, None);
            }
            let Some(digest) = attempt.waits_for() else { continue };
            // The others' turn comes when one of these is done.
            if self.fetching.contains(digest) || self.fetching.len() >= code::FETCHES {
                continue;
            }
            // Not reached without them: the attempt was refused when it was assigned, and the agent not started.
            let (Some(directory), Some(storage)) = (self.settings.code.clone(), self.settings.storage.clone()) else {
                continue;
            };
            let digest = digest.to_owned();
            self.fetching.insert(digest.clone());
            self.fetches.spawn(async move {
                let had = match &*storage {
                    Objects::Bucket(bucket) => code::have(&directory, &digest, bucket, at).await,
                    Objects::Directory(_) => Had::Refused("published code is in a bucket only".into()),
                };
                (digest, had)
            });
        }
    }

    /// The code of `digest` was looked for: every attempt that waits for it is forked with its file, or refused. If the
    /// store did not say, they wait on and it is asked again, until their preparing deadline drops them.
    fn fetched(&mut self, digest: &str, had: &Had) {
        self.fetching.remove(digest);
        let now = self.now();
        let mut refused = Vec::new();
        for attempt in self.attempts.values_mut().filter(|attempt| attempt.waits_for() == Some(digest)) {
            match (had, &self.host) {
                (Had::Ready(file), Some((_, host))) => attempt.fork(host, Some(file)),
                (Had::Refused(reason), _) => {
                    // The task did nothing wrong: what is in the bucket, or this machine, is the platform's.
                    let refusal = Some(Refusal { reason: reason.clone(), retry: true, infra: true });
                    attempt.stage = Stage::Prepared { accepted: now, asked: now, process: None, writer: None, refusal };
                    refused.push(attempt.token);
                }
                (Had::Ready(_), None) | (Had::Away, _) => {}
            }
        }
        for token in refused {
            self.say(from_agent::Message::Accepted(token));
        }
        self.fork_waiting();
    }

    fn start(&mut self, key: Key) {
        let now = self.now();
        let Some(attempt) = self.attempts.get_mut(&key) else { return };
        let Stage::Prepared { accepted, .. } = attempt.stage else { return };
        // Too late: the core may have given up on it.
        if now >= accepted + self.settings.start {
            return self.discard(key, "its Start came too late");
        }
        let Stage::Prepared { process, writer, refusal, .. } =
            std::mem::replace(&mut attempt.stage, Stage::Dying { report: None })
        else {
            return;
        };
        let ready = match (refusal, process, writer, &attempt.start) {
            (Some(refusal), process, writer, _) => Err((refusal, process, writer)),
            (None, Some(process), Some(writer), Some(_)) => Ok((process, writer)),
            (None, process, writer, _) => {
                let refusal = Refusal { reason: "the agent never prepared it".into(), retry: true, infra: true };
                Err((refusal, process, writer))
            }
        };
        let (process, writer) = match ready {
            Ok(ready) => ready,
            Err((refusal, process, writer)) => {
                // The reason may quote the task's own error, which may quote its data.
                warn!(?key, infra = refusal.infra, "the attempt fails");
                debug!(?key, "the attempt fails: {}", refusal.reason);
                // It holds the secrets, and its result may wait for a leader for long.
                attempt.start = None;
                attempt.stage = Stage::Dying { report: Some(failure(refusal.retry, refusal.infra, refusal.reason)) };
                return self.end(key, true, process, writer);
            }
        };
        // Its lease is kept from now on; its user code starts once the record is on disk (see `wrote`).
        let ends = accepted + attempt.lease;
        attempt.stage = Stage::Running {
            process: process.clone(),
            writer,
            started: now,
            ends,
            credited: accepted,
            asked: accepted,
            recorded: false,
            answered: false,
        };
        self.write(Write::Record(Record { key, process }));
    }

    fn wrote(&mut self, done: Written) {
        match done {
            Written::Recorded(key, recorded) => {
                self.disk(recorded.is_ok());
                // Its lease, start window or timeout ran out while the write took: `tick` ends it, unstarted.
                let now = self.now();
                if recorded.is_ok()
                    && self.attempts.get(&key).and_then(|attempt| self.due(attempt)).is_some_and(|due| due <= now)
                {
                    return;
                }
                let Some(attempt) = self.attempts.get_mut(&key) else { return };
                let Stage::Running { writer, recorded: slot @ false, .. } = &mut attempt.stage else { return };
                match recorded {
                    Ok(()) => {
                        *slot = true;
                        // A closed connection shows up as the process's end. A full one is the task's doing: it left
                        // its answers unread before it started.
                        if let Some(start) = attempt.start.take()
                            && let Err(mpsc::error::TrySendError::Full(_)) = writer.try_send(line(&start))
                        {
                            self.die(key, Some(failure(false, false, unread())));
                        }
                    }
                    Err(error) => {
                        error!(?key, "cannot record the attempt, so it does not start: {error}");
                        self.die(key, Some(failure(true, true, format!("the agent cannot record it: {error}"))));
                    }
                }
            }
            Written::Epoch(written) => self.disk(written),
            Written::Finished(result, written) => {
                self.disk(written);
                let Some(key) = result.token.as_ref().map(key) else { return };
                let now = self.now();
                let Some(attempt) = self.attempts.get_mut(&key) else { return };
                if !matches!(attempt.stage, Stage::Dying { report: None }) {
                    return;
                }
                attempt.stage = Stage::Finished { sent: now, order: self.finishes, result: result.clone() };
                self.finishes += 1;
                if self.delivered().contains(&key) {
                    self.say(from_agent::Message::Result(result));
                }
            }
        }
    }

    fn abandon(&mut self, key: Key) {
        match self.attempts.get(&key).map(|attempt| &attempt.stage) {
            Some(Stage::Preparing { .. } | Stage::Prepared { .. }) => self.discard(key, "the core abandoned it"),
            // Its code has not started: it never does, and its record is removed once written.
            Some(Stage::Running { recorded: false, .. }) => {
                info!(?key, "abandoned by the core before its record was written");
                self.die(key, None);
            }
            Some(_) => {}
            None => self.forget(key),
        }
    }

    fn kill(&mut self, key: Key) {
        match self.attempts.get(&key).map(|attempt| &attempt.stage) {
            Some(Stage::Preparing { .. } | Stage::Prepared { .. } | Stage::Running { .. }) => {
                info!(?key, "killed on the core's order");
                self.die(key, Some(failure(false, false, "killed on the core's order")));
            }
            Some(_) => {}
            None => self.forget(key),
        }
    }

    /// Credits the lease from when exactly that renewal was sent.
    fn renewed(&mut self, renewed: &proto::Renewed) {
        let Some(token) = renewed.token else { return };
        let Some((renewed_key, sent)) = self.unanswered.remove(&renewed.seq) else { return };
        if renewed_key != key(&token) {
            return;
        }
        // An older renewal was sent earlier, so its answer could not extend the lease further.
        self.unanswered.retain(|seq, (other, _)| *other != renewed_key || *seq > renewed.seq);
        if let Some(Attempt { stage: Stage::Running { ends, credited, .. }, .. }) = self.attempts.get_mut(&renewed_key)
        {
            *ends = (*ends).max(sent + ms(renewed.lease_ms));
            *credited = (*credited).max(sent);
        }
    }

    fn settled(&mut self, key: Key) {
        if matches!(self.attempts.get(&key).map(|attempt| &attempt.stage), Some(Stage::Finished { .. })) {
            self.write(Write::Forget(key));
            self.remove(key);
        }
    }

    fn runner(&mut self, event: Event) {
        match event {
            Event::Opened(conn, writer, pid) => {
                let silent = self.conns.values().filter(|(role, _)| matches!(role, Role::New(_))).count();
                // Dropping its writer closes it.
                if silent >= self.settings.capacity as usize + SILENT_SPARE {
                    warn!(?pid, silent, "refused a runner connection: too many have not said who they are");
                    return;
                }
                self.conns.insert(conn, (Role::New(writer), pid));
            }
            Event::Closed(conn) => match self.conns.remove(&conn) {
                Some((Role::Host, _)) => {
                    warn!("the runner host disconnected");
                    self.host = None;
                }
                Some((Role::Task(key), _)) => self.process_gone(key, "its connection closed"),
                _ => {}
            },
            Event::Line(conn, message) => self.line(conn, message),
        }
    }

    /// A connection says what it is once, and then only what fits that role. Anything else closes it.
    fn line(&mut self, conn: Conn, message: FromRunner) {
        let Some((role, pid)) = self.conns.get(&conn) else { return };
        let pid = *pid;
        match (role, message) {
            (Role::New(_), FromRunner::Host(runner::Host { protocol, features })) => {
                if !self.may_host(pid) {
                    warn!(?pid, "refused a runner host that is not the one this agent runs");
                    self.conns.remove(&conn);
                    return;
                }
                // It may be from before packed code: it would skip `code` and run a module of its own, as if that were
                // what was published. Every host that says a number knows it.
                if protocol.is_none() && self.settings.code.is_some() {
                    error!(
                        ?pid,
                        "refused the runner host: it says no number of the runner protocol, so the ostro package beside \
                         this agent is older than published code needs (OSTRO_CODE), and no task runs here until the \
                         package is a newer one or OSTRO_CODE is not set"
                    );
                    self.conns.remove(&conn);
                    return;
                }
                let protocol = protocol.unwrap_or(runner::UNSAID);
                if protocol != runner::PROTOCOL {
                    let older = if protocol > runner::PROTOCOL { "the agent" } else { "the ostro package" };
                    error!(
                        ?pid,
                        "refused the runner host: it speaks the runner protocol {protocol} and this agent {}: {older} \
                         is the older one, and no task runs here until both are of the same number",
                        runner::PROTOCOL
                    );
                    self.conns.remove(&conn);
                    return;
                }
                let Some((Role::New(writer), _)) = self.conns.insert(conn, (Role::Host, pid)) else { return };
                info!(?pid, "the runner host connected");
                self.had_host = pid.or(Some(0));
                self.host_knows_secrets = features.iter().any(|feature| feature == SECRETS);
                self.host = Some((conn, writer));
                self.fork_waiting();
            }
            (Role::New(_), FromRunner::Hello { id }) => {
                let Some((Role::New(writer), _)) = self.conns.remove(&conn) else { return };
                // Every prepared attempt is compared, in constant time, so the answer does not tell how close a
                // guess came. Only one waiting for its connection can match: an id is good once.
                let waiting = self.attempts.iter_mut().filter(|(_, attempt)| {
                    matches!(attempt.stage, Stage::Preparing { writer: None, .. }) && same(&attempt.id, &id)
                });
                let Some((&key, attempt)) = waiting.last() else {
                    warn!(?pid, "a task process presented an id of no attempt waiting for one: closed");
                    return;
                };
                if let Stage::Preparing { writer: slot, .. } = &mut attempt.stage {
                    *slot = Some(writer);
                }
                debug!(?key, ?pid, "a task process connected");
                self.conns.insert(conn, (Role::Task(key), pid));
                self.prepared(key);
            }
            (Role::Host, FromRunner::Forked { id, pid: child }) => {
                let waiting = self.attempts.iter_mut().filter(|(_, attempt)| {
                    matches!(attempt.stage, Stage::Preparing { process: None, child: None, .. })
                        && same(&attempt.id, &id)
                });
                if let Some((&key, attempt)) = waiting.last() {
                    if let Stage::Preparing { child: slot, .. } = &mut attempt.stage {
                        *slot = Some(child);
                    }
                    // Only the host's own child: a pid reused meanwhile is somebody else's process.
                    let identify = procs::identify(child, pid);
                    self.identifying.spawn(async move { (key, identify.await) });
                }
            }
            (Role::Host, FromRunner::Exited { pid, status }) => {
                let held = self.attempts.iter().find_map(|(key, attempt)| match &attempt.stage {
                    Stage::Preparing { child: Some(child), .. } if *child == pid => Some(*key),
                    Stage::Preparing { process: Some(process), .. }
                    | Stage::Prepared { process: Some(process), .. }
                    | Stage::Running { process, .. }
                        if process.pid == pid =>
                    {
                        Some(*key)
                    }
                    _ => None,
                });
                if let Some(key) = held {
                    self.process_gone(key, &format!("its process ended with {status}"));
                }
            }
            (&Role::Task(key), FromRunner::Ready {}) => self.ready(key, Ok(())),
            (&Role::Task(key), FromRunner::Broken { reason }) => self.ready(key, Err(Refusal::of_task(reason))),
            (&Role::Task(key), request @ (FromRunner::WriteUrl(_) | FromRunner::ReadUrl(_))) => {
                self.url(key, request);
            }
            (&Role::Task(key), FromRunner::Result { outputs }) => {
                if self.runs_unanswered(key) {
                    self.answered(key, outputs);
                }
            }
            (&Role::Task(key), FromRunner::Failure { retry, reason }) => {
                if self.runs_unanswered(key) {
                    let reason = self.attempts.get(&key).map_or_else(String::new, |attempt| attempt.hide(reason));
                    info!(?key, retry, "the task failed");
                    debug!(?key, "the task failed: {reason}");
                    self.die(key, Some(failure(retry, false, reason)));
                }
            }
            (role, message) => {
                warn!(conn, ?pid, kind = message.kind(), "a runner message that does not fit its sender: closed");
                match role {
                    &Role::Task(key) => self.process_gone(key, "its process broke the protocol"),
                    Role::Host => self.host = None,
                    Role::New(_) => {}
                }
                self.conns.remove(&conn);
            }
        }
    }

    /// Its code runs and has not answered yet.
    fn runs_unanswered(&self, key: Key) -> bool {
        let stage = self.attempts.get(&key).map(|attempt| &attempt.stage);
        matches!(stage, Some(Stage::Running { recorded: true, answered: false, .. }))
    }

    /// Answers a task process's request for a URL on its own connection: only while its code runs, and only for
    /// what its attempt declared. Anything else is refused there, never answered with a URL close to what was asked;
    /// the task may go on and fail by itself.
    fn url(&mut self, key: Key, request: FromRunner) {
        let at = (self.wall)();
        let Some(attempt) = self.attempts.get(&key) else { return };
        let writer = match &attempt.stage {
            Stage::Preparing { writer: Some(writer), .. }
            | Stage::Prepared { writer: Some(writer), .. }
            | Stage::Running { writer, .. } => writer,
            _ => return,
        };
        let answer = match &self.settings.storage {
            _ if !self.runs_unanswered(key) => Err("a URL is given only while the task runs".to_owned()),
            None => Err("this agent has no object storage".to_owned()),
            Some(storage) => url(storage, &attempt.values, request, at),
        };
        let answer = answer.unwrap_or_else(|reason| {
            debug!(?key, "refused a URL: {}", attempt.hide(reason.clone()));
            ToRunner::Refused { reason }
        });
        let started = matches!(attempt.stage, Stage::Running { .. });
        // A closed connection shows up as the process's end.
        if let Err(mpsc::error::TrySendError::Full(_)) = writer.try_send(line(&answer)) {
            info!(?key, "the task asks for URLs without reading the answers");
            if started {
                self.die(key, Some(failure(false, false, unread())));
            } else {
                // Before `Start` the core may not hold it yet: a report now would have it assigned again for free.
                self.refuse(key, unread());
            }
        }
    }

    /// The task's answer. An inline value goes on as written; for an output in storage the agent asks storage what
    /// is there, and builds the reference from that alone. An answer the attempt did not declare so fails it as the
    /// task's own, without retry: it would answer the same again. An inline answer whose name was not declared is
    /// passed on for the core to refuse, so that this agent works with a leader that does not send the declaration.
    fn answered(&mut self, key: Key, outputs: Vec<Output>) {
        let Some(attempt) = self.attempts.get_mut(&key) else { return };
        let answers = check(&attempt.values, outputs).and_then(|answers| match attempt.masks.get() {
            Some(masks) => holds_no_secret(masks, &answers).map(|()| answers),
            None => Ok(answers),
        });
        let answers = match answers {
            Ok(answers) => answers,
            Err(reason) => {
                let reason = attempt.hide(reason);
                info!(?key, "the task answered other than declared");
                debug!(?key, "the task answered other than declared: {reason}");
                return self.die(key, Some(failure(false, false, reason)));
            }
        };
        let inline: Option<Vec<proto::Data>> = answers
            .iter()
            .map(|answer| match answer {
                Answer::Inline(data) => Some(data.clone()),
                Answer::Stored { .. } => None,
            })
            .collect();
        if let Some(outputs) = inline {
            return self.die(key, Some(Outcome::Success(proto::Success { outputs })));
        }
        // Not reached while an attempt with outputs by reference is refused on an agent without storage; were it
        // reached, the outputs are not dropped: the attempt is the platform's failure.
        let Some(storage) = self.settings.storage.clone() else {
            return self.die(key, Some(failure(true, true, "this agent has no object storage")));
        };
        if let Stage::Running { answered, .. } = &mut attempt.stage {
            *answered = true;
        }
        let at = (self.wall)();
        self.storing.spawn(async move { (key, build_within(BUILD_MAX, &storage, answers, at).await) });
    }

    /// Storage has said what is there: the outcome is reported once the task's processes are gone.
    fn stored(&mut self, key: Key, outcome: Outcome) {
        let stage = self.attempts.get(&key).map(|attempt| &attempt.stage);
        if matches!(stage, Some(Stage::Running { answered: true, .. })) {
            if let Outcome::Failure(failure) = &outcome {
                warn!(?key, infra = failure.infra, "its outputs cannot be reported: {}", failure.reason);
            }
            self.die(key, Some(outcome));
        }
    }

    /// Only the runner host the agent started, while it has no host; or, when it starts none, the first one.
    fn may_host(&self, pid: Option<u32>) -> bool {
        if self.host.is_some() {
            return false;
        }
        match &self.supervised {
            Some(started) => pid.is_some() && *started.borrow() == pid && self.had_host != pid,
            None => self.had_host.is_none(),
        }
    }

    fn ready(&mut self, key: Key, ready: Result<(), Refusal>) {
        if let Some(Attempt { stage: Stage::Preparing { ready: slot @ None, .. }, .. }) = self.attempts.get_mut(&key) {
            *slot = Some(ready);
            self.prepared(key);
        }
    }

    /// A process table that cannot be read proves nothing. An attempt with no refusal held then waits for its
    /// preparing deadline; one with a refusal held is refused without its process, as when none is found.
    fn identified(&mut self, key: Key, process: std::io::Result<Option<Proc>>) {
        let Some(Attempt { stage: Stage::Preparing { process: slot @ None, ready, .. }, .. }) =
            self.attempts.get_mut(&key)
        else {
            return self.found_late(key, process);
        };
        match process {
            Ok(Some(process)) => {
                *slot = Some(process);
                self.prepared(key);
            }
            Ok(None) => {
                self.refuse(key, "its process was not found when looked up".into());
                self.accept(key);
            }
            Err(error) => {
                error!(?key, "cannot look up its process: {error}");
                if matches!(ready, Some(Err(_))) {
                    self.accept(key);
                }
            }
        }
    }

    /// A lookup that answers once the attempt has left `Preparing`. A refusal accepted without its process takes it,
    /// so that `start` or `discard` ends it before anything is told. A process of an attempt the agent no longer
    /// holds, or already ends, is ended with nothing reported for it: the lookup tied it to the host's child by its
    /// start, so no other process with its pid is signalled.
    fn found_late(&mut self, key: Key, process: std::io::Result<Option<Proc>>) {
        let Ok(Some(process)) = process else { return };
        match self.attempts.get_mut(&key).map(|attempt| &mut attempt.stage) {
            Some(Stage::Prepared { process: slot @ None, refusal: Some(_), .. }) => *slot = Some(process),
            None | Some(Stage::Dying { .. } | Stage::Finished { .. }) => {
                info!(?key, "ending a process found after its attempt was given up or ended");
                self.end(key, false, Some(process), None);
            }
            // Not reached: one lookup runs per attempt, any process these hold came from it, and an attempt accepted
            // without a process always holds a refusal.
            Some(Stage::Preparing { .. } | Stage::Prepared { .. } | Stage::Running { .. }) => {}
        }
    }

    /// Once the process is known, and either refused or connected and ready with the secrets it declares there, the
    /// attempt is accepted.
    fn prepared(&mut self, key: Key) {
        let Some(attempt) = self.attempts.get(&key) else { return };
        let ready = match &attempt.stage {
            Stage::Preparing { process: Some(_), ready: Some(Err(_)), .. } => true,
            Stage::Preparing { process: Some(_), writer: Some(_), ready: Some(Ok(())), .. } => !attempt.lacks_secrets(),
            _ => false,
        };
        if ready {
            self.accept(key);
        }
    }

    /// Accepts a preparing attempt as it stands, with its process if one was identified. A refusal it holds fails
    /// it on `Start`, like an entrypoint that cannot be loaded: dropping it instead would have it assigned again and
    /// again at no cost to its retries.
    fn accept(&mut self, key: Key) {
        let now = self.now();
        let Some(attempt) = self.attempts.get_mut(&key) else { return };
        if !matches!(attempt.stage, Stage::Preparing { .. }) {
            return;
        }
        let Stage::Preparing { process, writer, ready, .. } =
            std::mem::replace(&mut attempt.stage, Stage::Dying { report: None })
        else {
            return;
        };
        let refusal = ready.and_then(Result::err);
        attempt.stage = Stage::Prepared { accepted: now, asked: now, process, writer, refusal };
        let token = attempt.token;
        self.say(from_agent::Message::Accepted(token));
    }

    /// Its own process ended, broke the protocol, flooded its queue or was not ready in time, before `Start`. Code
    /// of the flow already runs while an attempt is prepared (annotations, at-fork hooks), so this is the task's failure,
    /// told on `Start`. It is reported only once the process and all it started are gone: `start` ends it, or
    /// `discard` if no `Start` comes. So a refusal is held, unaccepted, until the process is identified; if the lookup
    /// finds none, fails or has not answered by the preparing deadline, it is accepted without one (see `identified`
    /// and `tick`); a process the lookup finds after that deadline, but before `Start`, is still ended first (see
    /// `found_late`).
    fn refuse(&mut self, key: Key, reason: String) {
        let Some(attempt) = self.attempts.get_mut(&key) else { return };
        match &mut attempt.stage {
            // A refusal it already has, such as a broken entrypoint, is the better reason.
            Stage::Preparing { ready: Some(Err(_)), .. } | Stage::Prepared { refusal: Some(_), .. } => return,
            Stage::Preparing { ready, .. } => *ready = Some(Err(Refusal::of_task(reason))),
            Stage::Prepared { refusal, .. } => *refusal = Some(Refusal::of_task(reason)),
            _ => return,
        }
        info!(?key, "it fails on Start: its process ended, flooded its queue or was not ready while it was prepared");
        self.prepared(key);
    }

    /// Its process ended by itself.
    fn process_gone(&mut self, key: Key, why: &str) {
        match self.attempts.get(&key).map(|attempt| &attempt.stage) {
            // It answered: its answer stands.
            Some(Stage::Running { answered: true, .. }) => {}
            Some(Stage::Preparing { .. } | Stage::Prepared { .. }) => {
                self.refuse(key, format!("its process ended while it was prepared: {why}"));
            }
            Some(Stage::Running { .. }) => {
                // The task's own even while the runner host is down: a task can end its host, so the host's
                // state is no proof that the end was not the task's doing.
                warn!(?key, "the task ended without a result: {why}");
                let host = if self.host.is_none() { ", and the runner host was lost" } else { "" };
                self.die(key, Some(failure(true, false, format!("the task ended without a result: {why}{host}"))));
            }
            _ => {}
        }
    }

    /// Ends the attempt's processes, then reports `report`, if any.
    fn die(&mut self, key: Key, report: Option<Outcome>) {
        let Some(attempt) = self.attempts.get_mut(&key) else { return };
        // It may hold secrets, and the attempt is kept until a leader has settled its result.
        attempt.start = None;
        // Every report of an attempt that may have its secrets passes here.
        let report = report.map(|outcome| match outcome {
            Outcome::Failure(failure) => {
                Outcome::Failure(proto::Failure { reason: attempt.hide(failure.reason), ..failure })
            }
            success => success,
        });
        let (process, writer) = match std::mem::replace(&mut attempt.stage, Stage::Dying { report }) {
            Stage::Preparing { process, writer, .. } | Stage::Prepared { process, writer, .. } => (process, writer),
            Stage::Running { process, writer, .. } => (Some(process), Some(writer)),
            other => {
                attempt.stage = other;
                return;
            }
        };
        self.unanswered.retain(|_, (renewed, _)| *renewed != key);
        self.end(key, true, process, writer);
    }

    /// Forgets a prepared attempt the core gave up, or that never had a process, and ends its process.
    fn discard(&mut self, key: Key, why: &str) {
        let Some(attempt) = self.attempts.remove(&key) else { return };
        info!(?key, "discarded: {why}");
        self.forget(key);
        if let Stage::Preparing { process, writer, .. } | Stage::Prepared { process, writer, .. } = attempt.stage {
            self.end(key, false, process, writer);
        }
    }

    /// Ends the process and all it started; the attempt's report, if it `reports`, waits for that. The connection stays
    /// open until then: a task process exits when it closes, and what it started would no longer hang together.
    fn end(&mut self, key: Key, reports: bool, process: Option<Proc>, writer: Option<Writer>) {
        let grace = self.settings.grace;
        let over = self.logs.as_ref().map(Logs::over);
        self.ending.spawn(async move {
            if let Some(process) = process {
                while let Err(error) = procs::end(std::slice::from_ref(&process), grace).await {
                    error!("cannot end process {}: {error}", process.pid);
                    sleep(Duration::from_secs(1)).await;
                }
            }
            drop(writer);
            if let Some(over) = over {
                over(key);
            }
            reports.then_some(key)
        });
    }

    /// Its processes are gone. A report is written first and sent once it is (see `wrote`); meanwhile the attempt
    /// stays Dying, with nothing left to report.
    fn dead(&mut self, key: Key) {
        let Some(attempt) = self.attempts.get_mut(&key) else { return };
        let Stage::Dying { report } = &mut attempt.stage else { return };
        match report.take() {
            Some(outcome) => {
                let result = proto::Result { token: Some(attempt.token), outcome: Some(outcome) };
                self.write(Write::Finish(result));
            }
            None => {
                self.write(Write::Unrecord(key));
                self.remove(key);
            }
        }
    }

    fn remove(&mut self, key: Key) {
        self.attempts.remove(&key);
        self.forget(key);
    }

    /// Remembers that the agent does not hold it.
    fn forget(&mut self, key: Key) {
        self.gone.insert(key);
        if self.gone.len() > REMEMBERED {
            self.gone.pop_first();
        }
    }

    fn renew(&mut self, key: Key, now: Instant) {
        let Some(Attempt { stage: Stage::Running { asked, .. }, token, .. }) = self.attempts.get_mut(&key) else {
            return;
        };
        *asked = now;
        let token = *token;
        self.renewals += 1;
        self.unanswered.insert(self.renewals, (key, now));
        self.say(from_agent::Message::Renew(proto::Renew { token: Some(token), seq: self.renewals }));
    }

    fn resend(&mut self, which: Key, now: Instant, delivered: &HashSet<Key>) {
        let Some(Attempt { stage: Stage::Finished { sent, result, .. }, .. }) = self.attempts.get_mut(&which) else {
            return;
        };
        *sent = now;
        if delivered.contains(&which) {
            let result = result.clone();
            self.say(from_agent::Message::Result(result));
        }
    }

    /// When the attempt next needs attention.
    fn due(&self, attempt: &Attempt) -> Option<Instant> {
        let Settings { again, accept, start, resend, .. } = self.settings;
        match &attempt.stage {
            Stage::Preparing { since, .. } => Some(*since + accept),
            Stage::Prepared { accepted, asked, .. } => Some((*asked + again).min(*accepted + start)),
            Stage::Running { started, ends, credited, asked, recorded, answered, .. } => {
                let quarter = attempt.lease / 4;
                // Not renewed before its record is written: it has not started, and ends as a prepared attempt
                // would. Nothing was renewed yet, so `credited` is still when it was accepted.
                let next = if !recorded {
                    *credited + start
                } else if credited < asked {
                    *asked + quarter.min(again)
                } else {
                    *asked + quarter
                };
                // Its code is done once it answered: the time storage takes is not the task's.
                let timeout = attempt.timeout.filter(|_| !answered).map(|timeout| *started + timeout);
                Some(next.min(*ends).min(timeout.unwrap_or(*ends)))
            }
            Stage::Dying { .. } => None,
            Stage::Finished { sent, .. } => Some(*sent + resend),
        }
    }

    fn next_due(&self) -> Option<Instant> {
        // A writer that ended is not probed: its probe would stay due for good.
        let probe = self.probe.filter(|_| !self.writer_gone);
        self.attempts.values().filter_map(|attempt| self.due(attempt)).chain(probe).min()
    }

    fn tick(&mut self, now: Instant) {
        // Rewriting the epoch it has is enough to learn whether the spool takes writes again.
        if let Some(probe) = self.probe.as_mut().filter(|probe| **probe <= now && !self.writer_gone) {
            *probe = now + PROBE;
            self.write(Write::Epoch(self.epoch));
        }
        let due: Vec<Key> = self
            .attempts
            .iter()
            .filter(|(_, attempt)| self.due(attempt).is_some_and(|due| due <= now))
            .map(|(key, _)| *key)
            .collect();
        let Settings { again, accept, start, .. } = self.settings;
        let delivered = self.delivered();
        for key in due {
            let Some(attempt) = self.attempts.get_mut(&key) else { continue };
            let lacks_secrets = attempt.lacks_secrets();
            match &mut attempt.stage {
                // Whatever else is not ready, the store had all of its time.
                Stage::Preparing { process: Some(_), ready: None | Some(Ok(())), reading, .. } if lacks_secrets => {
                    let last = reading
                        .as_ref()
                        .and_then(|reading| reading.last.lock().unwrap_or_else(PoisonError::into_inner).take());
                    let (names, space) = (attempt.secrets.join("`, `"), &attempt.values.place.namespace);
                    let ms = accept.as_millis();
                    let reason = match last {
                        Some(last) => format!("{last}; it was asked again for {ms} ms"),
                        None => format!("the secrets of namespace `{space}` (`{names}`) were not there in {ms} ms"),
                    };
                    warn!(?key, "the attempt fails: {reason}");
                    self.deny(key, Refusal { reason, retry: true, infra: true });
                }
                // Of packed code nothing runs before `Start`, and the store may have had most of the time: that is not
                // the task's doing, so such a one is dropped below.
                Stage::Preparing { process: Some(_), .. } if attempt.code.is_none() => {
                    self.refuse(key, format!("it was not ready in {} ms", accept.as_millis()));
                    self.accept(key);
                }
                // Refused, and its process still unknown: the refusal is the task's doing, and stays charged. A
                // lookup that finds the process before `Start` still hands it over (see `found_late`).
                Stage::Preparing { ready: Some(Err(_)), .. } => self.accept(key),
                // No process of it was identified: none was forked, its lookup failed or is pending, or the host
                // said nothing. The agent cannot confirm such a process gone, and its own failure to find one is not
                // the task's doing. One that a pending lookup finds later is ended all the same.
                Stage::Preparing { .. } => self.discard(key, "it was not prepared in time"),
                Stage::Prepared { accepted, .. } if now >= *accepted + start => self.discard(key, "no Start came"),
                Stage::Prepared { asked, .. } => {
                    if now >= *asked + again {
                        *asked = now;
                        let token = attempt.token;
                        self.say(from_agent::Message::AskStart(token));
                    }
                }
                Stage::Running { ends, .. } if now >= *ends => {
                    warn!(?key, "its lease ran out: killing it");
                    self.die(key, None);
                }
                Stage::Running { started, recorded, answered: false, .. }
                    if attempt.timeout.is_some_and(|timeout| now >= *started + timeout) =>
                {
                    let limit = attempt.timeout.map_or(0, |timeout| timeout.as_millis());
                    // Unrecorded, none of its code ran: the disk had all of its time.
                    let (infra, what) = if *recorded {
                        (false, "it ran out of time")
                    } else {
                        (true, "its record was not written before it ran out of time")
                    };
                    warn!(?key, infra, "{what}: killing it");
                    self.die(key, Some(failure(true, infra, format!("{what}: {limit} ms"))));
                }
                Stage::Running { recorded: false, credited, .. } if now >= *credited + start => {
                    info!(?key, "its record was not written within the start window: discarding it");
                    self.die(key, None);
                }
                Stage::Running { recorded: false, .. } => {}
                Stage::Running { .. } => self.renew(key, now),
                Stage::Finished { .. } => self.resend(key, now, &delivered),
                Stage::Dying { .. } => {}
            }
        }
    }

    /// Ends every process it started and waits until they are gone. It reports nothing more: records and results
    /// stay on disk for the next start.
    async fn shutdown(mut self) {
        // ponytail: an answer storage is still being asked about is lost, the platform's failure, and the task runs
        // again; waiting for it would hold every other attempt's kill and every renewal. Keep the run loop going for
        // such attempts alone (no new work taken) if a stop during a store fault becomes common.
        info!("stopping: ending every task");
        let keys: Vec<Key> = self.attempts.keys().copied().collect();
        for key in keys {
            let Some(attempt) = self.attempts.get_mut(&key) else { continue };
            // A running attempt keeps its record, so that the next agent reports it failed.
            let ended = match std::mem::replace(&mut attempt.stage, Stage::Dying { report: None }) {
                Stage::Preparing { process, writer, .. } | Stage::Prepared { process, writer, .. } => (process, writer),
                Stage::Running { process, writer, .. } => (Some(process), Some(writer)),
                other => {
                    attempt.stage = other;
                    continue;
                }
            };
            self.end(key, false, ended.0, ended.1);
        }
        // A lookup still running may find a process of an attempt just ended: it is ended too.
        while let Some(found) = self.identifying.join_next().await {
            if let Ok((key, process)) = found {
                self.identified(key, process);
            }
        }
        // Nobody waits for these any more: each ends the program it runs, and what that started.
        while self.readings.join_next().await.is_some() {}
        // An attempt that already had its answer is spooled once its processes are dead.
        while let Some(ended) = self.ending.join_next().await {
            if let Ok(Some(key)) = ended {
                self.dead(key);
            }
        }
        // The writer ends once every write asked for is done, unless the disk hangs. Its bound is its own, not the
        // tasks' kill-after: a short kill-after would otherwise lose a result to a write that is merely slow. What it
        // has not written is recovered from what it has: a result not written leaves its record, so the next agent
        // reports a failure for an attempt whose result was never sent. Logs that are not in the store yet are left to
        // it too: a stop does not wait for storage.
        let Self { disk, writing, settings, .. } = self;
        drop(disk);
        let Some(writing) = writing else { return };
        let until = Instant::now() + settings.disk_wait;
        while !writing.is_finished() {
            if Instant::now() >= until {
                error!(
                    "the spool's writer is still writing: stopping without it; the next agent recovers from the disk"
                );
                return;
            }
            sleep(Duration::from_millis(20)).await;
        }
        if writing.join().is_err() {
            error!("the spool's writer failed");
        }
    }
}

/// What the attempt may ask URLs for and must answer, from its assignment.
fn values(token: &proto::Token, work: &proto::Work) -> Values {
    let place = Place {
        namespace: work.namespace.clone(),
        flow: work.flow.clone(),
        run: token.run,
        task: work.task.clone(),
        attempt: token.attempt,
        nonce: token.nonce,
    };
    let refs = work.inputs.iter().filter_map(|data| match &data.value {
        Some(proto::data::Value::Ref(stored)) => Some((data.name.clone(), stored.clone())),
        _ => None,
    });
    Values { place, outputs: work.outputs.clone(), refs: refs.collect() }
}

fn unread() -> String {
    format!("the task left more than {PENDING_LINES} answers unread")
}

/// The one field a URL request may hold.
fn named(fields: serde_json::Map<String, Value>, field: &str, kind: &str) -> Result<String, String> {
    match fields.get(field).and_then(Value::as_str) {
        Some(name) if fields.len() == 1 => Ok(name.to_owned()),
        _ => Err(format!("a `{kind}` request holds `{field}` and nothing else")),
    }
}

/// A write URL for an output declared by reference, or a read URL for exactly the version of an input by reference.
fn url(storage: &Objects, values: &Values, request: FromRunner, at: SystemTime) -> Result<ToRunner, String> {
    match request {
        FromRunner::WriteUrl(fields) => {
            let output = named(fields, "output", "write_url")?;
            match values.outputs.iter().find(|declared| declared.name == output) {
                None => Err(format!("output `{output}` is not declared")),
                Some(declared) if declared.inline => Err(format!("output `{output}` is declared inline")),
                Some(_) => {
                    let key = values.place.key(&output)?;
                    debug!(key, "handed out a write URL");
                    Ok(ToRunner::WriteUrl { url: storage.write_url(&key, at), output })
                }
            }
        }
        FromRunner::ReadUrl(fields) => {
            let input = named(fields, "input", "read_url")?;
            let Some((_, stored)) = values.refs.iter().find(|(name, _)| *name == input) else {
                return Err(format!("input `{input}` is not passed by reference"));
            };
            let key = storage.key_in(&stored.uri).map_err(|why| format!("input `{input}` {why}"))?;
            let url = storage.read_url(key, &stored.version_id, at);
            let url = url.ok_or_else(|| format!("input `{input}` names no version"))?;
            debug!(key, "handed out a read URL");
            Ok(ToRunner::ReadUrl { url, input })
        }
        other => Err(format!("`{}` is not a request for a URL", other.kind())),
    }
}

/// The task's outputs as it answered them, each of the kind its attempt declared, each once.
fn check(values: &Values, outputs: Vec<Output>) -> Result<Vec<Answer>, String> {
    let mut seen = HashSet::new();
    let mut answers = Vec::with_capacity(outputs.len());
    for Output { name, value, schema } in outputs {
        if !seen.insert(name.clone()) {
            return Err(format!("output `{name}` is answered twice"));
        }
        let stored = values.outputs.iter().any(|declared| declared.name == name && !declared.inline);
        answers.push(match (value, schema) {
            (Some(_), None) if stored => {
                return Err(format!("output `{name}` is declared by reference but was answered inline"));
            }
            (Some(value), None) => Answer::Inline(proto::Data {
                name,
                value: Some(proto::data::Value::InlineJson(value.get().to_owned())),
            }),
            (None, Some(schema)) if stored => {
                let key = values.place.key(&name)?;
                Answer::Stored { name, key, schema: schema.get().to_owned() }
            }
            (None, Some(_)) => return Err(format!("output `{name}` is not declared by reference but was answered so")),
            _ => return Err(format!("output `{name}` is answered with neither a value nor a schema, or with both")),
        });
    }
    Ok(answers)
}

/// What an answer says goes into the history: no secret of the attempt may be in it, in a value, in a name or in the
/// schema of a value in storage. What the task wrote to storage itself is not looked at.
fn holds_no_secret(masks: &Masks, answers: &[Answer]) -> Result<(), String> {
    for answer in answers {
        let (name, said) = match answer {
            Answer::Inline(proto::Data { name, value: Some(proto::data::Value::InlineJson(json)) }) => (name, json),
            Answer::Inline(proto::Data { name, .. }) => (name, name),
            Answer::Stored { name, schema, .. } => (name, schema),
        };
        if let Some(secret) = masks.held_by(name).or_else(|| masks.held_by_json(said)) {
            return Err(format!(
                "output `{name}` holds the secret `{secret}` or its password: what a task returns is kept in the \
                 history, so return what it needs the secret for and not the secret"
            ));
        }
    }
    Ok(())
}

/// `build`, past `bound` the platform's failure.
async fn build_within(bound: Duration, storage: &Objects, answers: Vec<Answer>, at: SystemTime) -> Outcome {
    let late = || failure(true, true, format!("storage did not say what the outputs hold within {bound:?}"));
    timeout(bound, build(storage, answers, at)).await.unwrap_or_else(|_| late())
}

/// The success to report, with a reference built from what storage says of each output in it. Nothing of the task's
/// answer but the schema goes into a reference, and nothing of it is sent to storage.
async fn build(storage: &Objects, answers: Vec<Answer>, at: SystemTime) -> Outcome {
    let mut outputs = Vec::with_capacity(answers.len());
    for answer in answers {
        let (name, key, schema_json) = match answer {
            Answer::Inline(data) => {
                outputs.push(data);
                continue;
            }
            Answer::Stored { name, key, schema } => (name, key, schema),
        };
        let found = match storage.stat(&key, at).await {
            Ok(found) => found,
            Err(Unstored::Missing) => return failure(false, false, format!("output `{name}` was not written")),
            Err(Unstored::Unavailable(why)) => {
                return failure(true, true, format!("storage cannot say what output `{name}` holds: {why}"));
            }
        };
        // ponytail: the ETag of a single PUT is the checksum, as every store returns one; a SHA-256 bound into the
        // write URL (`x-amz-checksum-sha256`) would be stronger and is the upgrade. No multipart upload.
        let stored = proto::Ref {
            uri: storage.uri(&key),
            version_id: found.version_id,
            checksum: format!("etag:{}", found.etag),
            size: found.size,
            schema_json,
        };
        outputs.push(proto::Data { name, value: Some(proto::data::Value::Ref(stored)) });
    }
    Outcome::Success(proto::Success { outputs })
}

/// 128 bits from the operating system, as hex.
pub fn secret() -> Result<String, getrandom::Error> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes)?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// Takes as long whatever the content, so a guess learns nothing from the time it took.
fn same(secret: &str, guess: &str) -> bool {
    let differ = secret.bytes().zip(guess.bytes()).fold(0u8, |differ, (a, b)| std::hint::black_box(differ | (a ^ b)));
    !secret.is_empty() && secret.len() == guess.len() && differ == 0
}

/// What the task process gets on `start`. An input or the params that are not JSON make the attempt fail on
/// `Start` instead.
fn start_line(work: &proto::Work) -> Result<ToRunner, String> {
    let inputs = work.inputs.iter().map(|data| {
        Ok(match &data.value {
            Some(proto::data::Value::InlineJson(text)) => {
                let value: Value =
                    serde_json::from_str(text).map_err(|error| format!("input {}: {error}", data.name))?;
                json!({"name": data.name, "value": value})
            }
            Some(proto::data::Value::Ref(stored)) => json!({"name": data.name, "ref": {
                "uri": stored.uri, "version_id": stored.version_id, "checksum": stored.checksum,
                "size": stored.size, "schema_json": stored.schema_json,
            }}),
            None => return Err(format!("input {} has no value", data.name)),
        })
    });
    let params = if work.params_json.is_empty() {
        json!({})
    } else {
        serde_json::from_str(&work.params_json).map_err(|error| format!("params: {error}"))?
    };
    let outputs = work.outputs.iter().map(|declared| json!({"name": declared.name, "inline": declared.inline}));
    Ok(ToRunner::Start {
        inputs: inputs.collect::<Result<_, String>>()?,
        params,
        partition: work.partition.clone(),
        attempt: work.attempt,
        idempotency_key: work.idempotency_key.clone(),
        outputs: outputs.collect(),
        secrets: Texts::new(),
    })
}

async fn receive(inbound: &mut Option<Streaming<ToAgent>>) -> Option<ToAgent> {
    match inbound {
        Some(stream) => stream.message().await.unwrap_or_else(|status| {
            warn!("the leader's stream failed: {status}");
            None
        }),
        None => std::future::pending().await,
    }
}

async fn attached<T>(connecting: &mut Option<JoinHandle<Result<T, Option<String>>>>) -> Result<T, Option<String>> {
    match connecting {
        Some(handle) => handle.await.unwrap_or(Err(None)),
        None => std::future::pending().await,
    }
}

async fn wait(until: Option<Instant>) {
    match until {
        Some(until) => sleep_until(until).await,
        None => std::future::pending().await,
    }
}

/// How long to wait before the next try to connect, after this many failures in a row.
fn backoff(failures: u32) -> Duration {
    RECONNECT.saturating_mul(1 << failures.min(8)).min(RECONNECT_MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tries_to_connect_come_less_often_after_failures() {
        let waits: Vec<_> = (0..6).map(|failures| backoff(failures).as_millis()).collect();
        assert_eq!(waits, [200, 400, 800, 1000, 1000, 1000]);
        assert_eq!(backoff(u32::MAX), RECONNECT_MAX);
    }

    fn attempt(run: i64, stage: Stage) -> (Key, Attempt) {
        let token = proto::Token { run, task: 0, attempt: 1, nonce: 1 };
        (key(&token), Attempt::of(token, stage))
    }

    fn settings() -> Settings {
        Settings {
            name: "a".into(),
            pool: "p".into(),
            capacity: 1,
            servers: vec![],
            token: OwnToken::None,
            again: Duration::from_secs(3),
            accept: Duration::from_secs(8),
            start: Duration::from_secs(10),
            resend: Duration::from_secs(5),
            grace: Duration::from_millis(100),
            disk_wait: Duration::from_secs(10),
            storage: None,
            keep_logs: false,
            log_flush: Duration::from_secs(2),
            commands: vec![],
            code: None,
            secrets: None,
        }
    }

    fn agent(name: &str) -> (Agent, std::path::PathBuf) {
        let directory = std::env::temp_dir().join(format!("ostro-agent-{name}-{}", std::process::id()));
        drop(std::fs::remove_dir_all(&directory));
        let (spool, _) = Spool::open(&directory).unwrap();
        (Agent::new(settings(), spool, vec![], vec![], 0, None).unwrap(), directory)
    }

    /// A wall clock the test moves.
    fn fake_wall(agent: &mut Agent) -> std::sync::Arc<std::sync::Mutex<SystemTime>> {
        let wall = std::sync::Arc::new(std::sync::Mutex::new(SystemTime::now()));
        let read = wall.clone();
        agent.wall = Box::new(move || *read.lock().unwrap());
        agent.checked.set(((agent.wall)(), Instant::now()));
        wall
    }

    /// The stage of an attempt that began just now under a 60 s lease, its record written or not.
    fn begun(agent: &Agent, process: Proc, writer: Writer, recorded: bool) -> Stage {
        let now = agent.now();
        let ends = now + Duration::from_secs(60);
        Stage::Running { process, writer, started: now, ends, credited: now, asked: now, recorded, answered: false }
    }

    /// A `sleep` running under a 60 s lease, its record written or not, with its start line still to send.
    async fn running(
        agent: &mut Agent,
        recorded: bool,
        seconds: &str,
    ) -> (Key, tokio::process::Child, mpsc::Receiver<String>) {
        let child = tokio::process::Command::new("sleep").arg(seconds).spawn().unwrap();
        let process = procs::identify(child.id().unwrap(), None).await.unwrap().unwrap();
        let (writer, lines) = mpsc::channel(PENDING_LINES);
        let (key, mut attempt) = attempt(1, begun(agent, process, writer, recorded));
        attempt.lease = Duration::from_secs(60);
        attempt.start = Some(ToRunner::Refused { reason: "stands for its start".into() });
        agent.attempts.insert(key, attempt);
        (key, child, lines)
    }

    /// After a suspend the timers fire late: the loop's own timer wakes it within a second, and a lease that ran out
    /// meanwhile is ended then. The leader never answers, so nothing else wakes the loop.
    #[tokio::test]
    async fn the_loop_notices_a_suspend_within_a_second() {
        let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let (mut agent, directory) = agent("wake");
        agent.settings.servers = vec![format!("http://{}", silent.local_addr().unwrap())];
        let wall = fake_wall(&mut agent);
        let (_, mut child, _lines) = running(&mut agent, true, "312").await;
        let (_events, heard) = mpsc::channel(8);
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let run = tokio::spawn(agent.run(heard, async {
            drop(stopped.await);
        }));
        sleep(Duration::from_millis(300)).await;
        *wall.lock().unwrap() += Duration::from_secs(120);
        let jumped = Instant::now();
        while child.try_wait().unwrap().is_none() && jumped.elapsed() < Duration::from_secs(4) {
            sleep(Duration::from_millis(20)).await;
        }
        let took = jumped.elapsed();
        drop(child.kill().await);
        stop.send(()).unwrap();
        run.await.unwrap();
        std::fs::remove_dir_all(directory).unwrap();
        assert!(took < Duration::from_secs(3), "the lease outlived the suspend by {took:?}");
    }

    /// The first decision after a wake counts the sleep: a record written just as the machine wakes does not start
    /// a task whose lease ran out meanwhile.
    #[tokio::test]
    async fn a_record_written_after_a_suspend_does_not_start_an_attempt_whose_lease_ran_out() {
        let (mut agent, directory) = agent("late");
        let wall = fake_wall(&mut agent);
        let (key, mut child, mut lines) = running(&mut agent, false, "313").await;
        *wall.lock().unwrap() += Duration::from_secs(120);
        agent.wrote(Written::Recorded(key, Ok(())));
        let started = lines.try_recv().is_ok();
        drop(child.kill().await);
        std::fs::remove_dir_all(directory).unwrap();
        assert!(!started, "a task started after its lease ran out");
    }

    /// Abandoned while its record is being written: the record that lands afterwards starts nothing, and the attempt
    /// ends with nothing to report.
    #[tokio::test]
    async fn an_attempt_abandoned_while_its_record_is_written_never_starts() {
        let (mut agent, directory) = agent("abandonpending");
        let (key, mut child, mut lines) = running(&mut agent, false, "315").await;
        agent.abandon(key);
        agent.wrote(Written::Recorded(key, Ok(())));
        let started = lines.try_recv().is_ok();
        let ended = matches!(agent.attempts.get(&key).map(|a| &a.stage), Some(Stage::Dying { report: None }));
        drop(child.kill().await);
        std::fs::remove_dir_all(directory).unwrap();
        assert!(!started, "an abandoned attempt started once its record was written");
        assert!(ended, "an abandoned attempt was not ended unreported");
    }

    /// With the writer gone nothing can be recorded: a start fails instead of running unrecorded, its result is
    /// still sent, and no new assignment is taken.
    #[tokio::test]
    async fn without_its_writer_the_agent_starts_nothing_and_takes_no_assignment() {
        let (mut agent, directory) = agent("nowriter");
        agent.disk = mpsc::unbounded_channel().0;
        let (key, mut child, mut lines) = running(&mut agent, false, "314").await;
        let Some(Stage::Running { process, .. }) = agent.attempts.get(&key).map(|a| &a.stage) else { unreachable!() };
        let process = process.clone();
        agent.write(Write::Record(Record { key, process }));
        let failed = matches!(
            agent.attempts[&key].stage,
            Stage::Dying { report: Some(Outcome::Failure(proto::Failure { infra: true, .. })) }
        );
        let ended = timeout(Duration::from_secs(10), agent.ending.join_next()).await.unwrap().unwrap().unwrap();
        agent.dead(ended.unwrap());
        let reported = matches!(agent.attempts[&key].stage, Stage::Finished { .. });
        let token = proto::Token { run: 2, task: 0, attempt: 1, nonce: 2 };
        agent.assign(proto::Assign { token: Some(token), work: Some(proto::Work::default()) });
        let taken = agent.attempts.len();
        drop(child.kill().await);
        std::fs::remove_dir_all(directory).unwrap();
        assert!(failed, "an unrecorded start did not fail");
        assert!(lines.try_recv().is_err(), "a task started unrecorded");
        assert!(reported, "the failure was not reported");
        assert_eq!(taken, 1, "an assignment was taken");
    }

    /// A Python attempt with nothing by reference: one this agent takes when it has room.
    fn python(run: i64) -> proto::Assign {
        let work = proto::Work { kind: proto::Kind::Python.into(), entrypoint: "m:f".into(), ..Default::default() };
        proto::Assign { token: Some(proto::Token { run, task: 0, attempt: 1, nonce: 9 }), work: Some(work) }
    }

    /// The capacities of the `Up`s said so far.
    fn told(said: &mut mpsc::Receiver<FromAgent>) -> Vec<u32> {
        let mut told = Vec::new();
        while let Ok(FromAgent { message: Some(message) }) = said.try_recv() {
            if let from_agent::Message::Up(up) = message {
                told.push(up.capacity);
            }
        }
        told
    }

    /// The disk refuses the record of a start: the agent tells the leader it has no room, once, and ignores an
    /// assignment that still comes (the core gives it up at no cost). Its own write a few seconds later succeeds: it
    /// tells its capacity again and takes the next assignment.
    #[tokio::test]
    async fn an_agent_whose_spool_refused_a_write_has_no_room_until_a_write_succeeds() {
        let (mut agent, directory) = agent("noroom");
        let (outbound, mut said) = mpsc::channel(64);
        agent.outbound = Some(outbound);
        let (host, mut forks) = mpsc::channel(PENDING_LINES);
        agent.host = Some((1, host));
        agent.tell_room();
        assert_eq!(told(&mut said), [] as [u32; 0], "told a room that did not change");
        let (key, mut child, _lines) = running(&mut agent, false, "381").await;
        agent.wrote(Written::Recorded(key, Err("made up: no space left on device".into())));
        agent.tell_room();
        agent.tell_room();
        let after_failure = told(&mut said);
        agent.assign(python(2));
        let taken_meanwhile = agent.attempts.len();
        let forked_meanwhile = forks.try_recv().is_ok();
        let silent = said.try_recv().is_err();
        let probe = agent.probe.unwrap();
        agent.tick(probe);
        let written = timeout(Duration::from_secs(10), agent.written.recv()).await.unwrap().unwrap();
        agent.wrote(written);
        agent.tell_room();
        agent.tell_room();
        let after_success = told(&mut said);
        agent.assign(python(3));
        let forked = forks.try_recv().is_ok();
        drop(child.kill().await);
        std::fs::remove_dir_all(directory).unwrap();
        assert_eq!(after_failure, [0], "no room not told once");
        assert_eq!(taken_meanwhile, 1, "an assignment was taken while the spool refused writes");
        assert!(!forked_meanwhile && silent, "an assignment was prepared or answered while the spool refused writes");
        assert_eq!(after_success, [1], "the capacity not told once again after a write succeeded");
        assert!(forked, "no assignment taken after a write succeeded");
    }

    /// A writer that ended does not come back: no room, told once.
    #[tokio::test]
    async fn an_agent_whose_spool_writer_ended_has_no_room() {
        let (mut agent, directory) = agent("noroomwriter");
        let (outbound, mut said) = mpsc::channel(64);
        agent.outbound = Some(outbound);
        agent.host = Some((1, mpsc::channel(8).0));
        agent.disk = mpsc::unbounded_channel().0;
        agent.write(Write::Epoch(1));
        agent.tell_room();
        agent.tell_room();
        let after_end = told(&mut said);
        agent.tick(agent.now() + PROBE * 2);
        agent.tell_room();
        let later = told(&mut said);
        // A write refused after the writer ended, as any record or result is.
        agent.disk(false);
        let due = agent.next_due();
        std::fs::remove_dir_all(directory).unwrap();
        assert_eq!(after_end, [0], "no room not told once");
        assert_eq!(later, [] as [u32; 0], "told again");
        assert_eq!(due, None, "a probe that nothing moves is waited for: the loop would spin");
    }

    /// No runner host connected, so no task can start: no room until one connects, and none again once it is gone.
    #[tokio::test]
    async fn an_agent_without_a_runner_host_has_no_room() {
        let (mut agent, directory) = agent("noroomhost");
        let (outbound, mut said) = mpsc::channel(64);
        agent.outbound = Some(outbound);
        let up = agent.up();
        agent.told = (up.capacity, up.features.clone());
        agent.tell_room();
        let before = told(&mut said);
        agent.runner(Event::Opened(1, mpsc::channel(8).0, None));
        agent.line(1, FromRunner::Host(runner::Host { protocol: Some(runner::PROTOCOL), features: vec![] }));
        agent.tell_room();
        agent.tell_room();
        let connected = told(&mut said);
        agent.runner(Event::Closed(1));
        agent.tell_room();
        let gone = told(&mut said);
        std::fs::remove_dir_all(directory).unwrap();
        assert_eq!((up.capacity, before), (0, vec![]), "room told before a runner host connected");
        assert_eq!(connected, [1], "the capacity not told once a runner host connected");
        assert_eq!(gone, [0], "room told after the runner host was gone");
    }

    /// The host said it forked, but the agent has not identified its child by the preparing deadline: one lookup
    /// failed, the other has not answered. Neither is the task's doing: both attempts are dropped, unaccepted, and
    /// assigned again at no cost.
    #[tokio::test]
    async fn a_forked_child_not_identified_by_the_preparing_deadline_is_dropped_unaccepted() {
        let (mut agent, directory) = agent("unidentified");
        let (outbound, mut said) = mpsc::channel(8);
        agent.outbound = Some(outbound);
        let now = agent.now();
        let keys: Vec<Key> = [(1, 4_000_001), (2, 4_000_002)]
            .into_iter()
            .map(|(run, child)| {
                let stage = Stage::Preparing {
                    since: now,
                    forked: true,
                    child: Some(child),
                    process: None,
                    writer: None,
                    ready: None,
                    reading: None,
                };
                let (key, preparing) = attempt(run, stage);
                agent.attempts.insert(key, preparing);
                key
            })
            .collect();
        agent.identified(keys[0], Err(std::io::Error::other("the process table cannot be read")));
        agent.tick(now + agent.settings.accept);
        let held: Vec<bool> = keys.iter().map(|key| agent.attempts.contains_key(key)).collect();
        let gone = keys.iter().all(|key| agent.gone.contains(key));
        let accepted = said.try_recv().ok();
        std::fs::remove_dir_all(directory).unwrap();
        assert_eq!(held, [false, false], "an attempt with no identified process was kept");
        assert!(gone, "a late assignment of a dropped attempt would be taken");
        assert!(accepted.is_none(), "an attempt with no identified process was accepted: {accepted:?}");
    }

    /// Storage the tests only sign for: nothing listens there.
    fn signing_only() -> Option<Arc<Objects>> {
        Some(Arc::new(storage_at("http://127.0.0.1:9")))
    }

    fn storage_at(endpoint: &str) -> Objects {
        let values = [endpoint, "ostro-bucket", "us-east-1", "agent-test-key", "agent-test-secret"];
        let get =
            |name: &str| crate::storage::VARIABLES.iter().position(|known| *known == name).map(|n| values[n].into());
        Objects::Bucket(Storage::from(get).unwrap().unwrap())
    }

    /// A running attempt of run `run` that declares `outputs` and has `inputs`, and the lines its task hears.
    fn declaring(
        agent: &mut Agent,
        run: i64,
        outputs: &[(&str, bool)],
        inputs: Vec<proto::Data>,
        recorded: bool,
    ) -> (Key, mpsc::Receiver<String>) {
        let (writer, lines) = mpsc::channel(PENDING_LINES);
        let process = Proc { pid: 0, started: String::new(), leads_group: false };
        let (key, mut attempt) = attempt(run, begun(agent, process, writer, recorded));
        let outputs = outputs.iter().map(|(name, inline)| proto::Declared { name: (*name).into(), inline: *inline });
        let work = proto::Work {
            namespace: "n".into(),
            flow: "f".into(),
            task: "t".into(),
            inputs,
            outputs: outputs.collect(),
            ..Default::default()
        };
        attempt.values = values(&attempt.token, &work);
        agent.attempts.insert(key, attempt);
        (key, lines)
    }

    fn by_ref(name: &str, uri: &str, version_id: &str) -> proto::Data {
        let stored = proto::Ref { uri: uri.into(), version_id: version_id.into(), ..Default::default() };
        proto::Data { name: name.into(), value: Some(proto::data::Value::Ref(stored)) }
    }

    fn ask(agent: &mut Agent, key: Key, lines: &mut mpsc::Receiver<String>, request: FromRunner) -> Value {
        agent.url(key, request);
        serde_json::from_str(&lines.try_recv().unwrap()).unwrap()
    }

    fn write_url(output: &str) -> FromRunner {
        serde_json::from_value(json!({"write_url": {"output": output}})).unwrap()
    }

    fn read_url(input: &str) -> FromRunner {
        serde_json::from_value(json!({"read_url": {"input": input}})).unwrap()
    }

    /// A URL only for an output of the attempt declared by reference, or for exactly the version of one of its
    /// inputs by reference, and only while its code runs. Every other request is refused on the connection.
    #[tokio::test]
    async fn a_url_is_given_only_for_what_the_attempt_declared() {
        let (agent, directory) = agent("urls");
        only_what_it_declared(
            agent,
            signing_only(),
            ["s3://ostro-bucket/", "s3://another-bucket/"],
            "v7",
            "bucket",
            |[write, read]| {
                assert!(write.starts_with("http://127.0.0.1:9/ostro-bucket/artifacts/n/f/1/t/1-1/table?"), "{write}");
                assert!(!write.contains("agent-test-secret") && !write.contains("versionId"), "{write}");
                assert!(read.starts_with("http://127.0.0.1:9/ostro-bucket/artifacts/n/f/7/u/1/return?"), "{read}");
                assert!(read.contains("&versionId=v7&X-Amz-Signature="), "not for exactly its version: {read}");
            },
        );
        std::fs::remove_dir_all(directory).unwrap();
    }

    /// The same of files: a reference of a bucket is as far from here as one of another bucket is from there.
    #[tokio::test]
    async fn a_file_url_is_given_only_for_what_the_attempt_declared() {
        let (agent, directory) = agent("fileurls");
        let local = Some(Arc::new(Objects::Directory(crate::storage::Directory::open(&directory).unwrap())));
        only_what_it_declared(
            agent,
            local,
            ["local://", "s3://ostro-bucket/"],
            "17",
            "local storage",
            |[write, read]| {
                let hash = |key: &str| ostro_blob::sha256(key.as_bytes());
                assert!(write.starts_with("file:///"), "{write}");
                assert!(write.ends_with(&format!("/objects/{}", hash("artifacts/n/f/1/t/1-1/table"))), "{write}");
                assert!(read.ends_with(&format!("/objects/{}.17", hash("artifacts/n/f/7/u/1/return"))), "{read}");
            },
        );
        std::fs::remove_dir_all(directory).unwrap();
    }

    /// `here` begins the URIs that are of `storage`, which refusals call `called`, and `another` some that are not.
    /// `right` looks at the write and the read URL that were given.
    fn only_what_it_declared(
        mut agent: Agent,
        storage: Option<Arc<Objects>>,
        [here, another]: [&str; 2],
        version: &str,
        called: &str,
        right: impl Fn([&str; 2]),
    ) {
        agent.settings.storage = storage;
        let inline = proto::Data { name: "n".into(), value: Some(proto::data::Value::InlineJson("1".into())) };
        let of = |root: &str| format!("{root}artifacts/n/f/7/u/1/return");
        let inputs = vec![
            by_ref("rows", &of(here), version),
            inline,
            by_ref("elsewhere", &of(another), version),
            by_ref("unpinned", &of(here), ""),
        ];
        let declared = [("table", false), ("return", true)];
        let (key, mut lines) = declaring(&mut agent, 1, &declared, inputs, true);
        let (other, mut other_lines) = declaring(&mut agent, 2, &[("theirs", false)], vec![], true);

        let write = ask(&mut agent, key, &mut lines, write_url("table"));
        let read = ask(&mut agent, key, &mut lines, read_url("rows"));
        let given = [&write["write_url"], &read["read_url"]].map(|given| given["url"].as_str().unwrap());
        right(given);
        let not_here = format!("input `elsewhere` is not in this agent's {called}");
        assert_eq!(ask(&mut agent, other, &mut other_lines, write_url("theirs"))["write_url"]["output"], "theirs");

        for (request, reason) in [
            (write_url("return"), "output `return` is declared inline"),
            (write_url("theirs"), "output `theirs` is not declared"),
            (write_url("rows"), "output `rows` is not declared"),
            (read_url("n"), "input `n` is not passed by reference"),
            (read_url("table"), "input `table` is not passed by reference"),
            (read_url("elsewhere"), not_here.as_str()),
            (read_url("unpinned"), "input `unpinned` names no version"),
        ] {
            assert_eq!(ask(&mut agent, key, &mut lines, request), json!({"refused": {"reason": reason}}));
        }
        assert_eq!(
            ask(&mut agent, other, &mut other_lines, write_url("table")),
            json!({"refused": {"reason": "output `table` is not declared"}}),
            "another attempt's output"
        );
        let (before, mut before_lines) = declaring(&mut agent, 3, &declared, vec![], false);
        let refused = ask(&mut agent, before, &mut before_lines, write_url("table"));
        assert_eq!(refused, json!({"refused": {"reason": "a URL is given only while the task runs"}}));
        agent.settings.storage = None;
        let refused = ask(&mut agent, key, &mut lines, write_url("table"));
        assert_eq!(refused, json!({"refused": {"reason": "this agent has no object storage"}}));
    }

    /// While the agent asks storage about an answer, the task's code is done: neither its timeout nor the end of its
    /// process fails it, and another answer is not taken. The lease still holds.
    #[tokio::test]
    async fn an_answer_being_checked_with_storage_is_not_ended_by_the_tasks_timeout_or_its_end() {
        let (mut agent, directory) = agent("storing");
        agent.settings.storage = signing_only();
        let (key, mut lines) = declaring(&mut agent, 1, &[("table", false)], vec![], true);
        let started = agent.now();
        if let Some(attempt) = agent.attempts.get_mut(&key) {
            attempt.timeout = Some(Duration::from_secs(1));
            attempt.lease = Duration::from_secs(60);
        }
        let answer: Output = serde_json::from_str(r#"{"name": "table", "schema": {}}"#).unwrap();
        agent.answered(key, vec![answer]);
        let storing = |agent: &Agent| matches!(agent.attempts[&key].stage, Stage::Running { answered: true, .. });
        assert!(storing(&agent), "the answer was not taken to storage");
        let late = json!({"refused": {"reason": "a URL is given only while the task runs"}});
        assert_eq!(ask(&mut agent, key, &mut lines, write_url("table")), late, "a URL after the answer");
        agent.tick(started + Duration::from_secs(2));
        assert!(storing(&agent), "the task's timeout ended it while storage was asked");
        agent.process_gone(key, "its connection closed");
        assert!(storing(&agent), "the end of its process failed it after it answered");
        agent.conns.insert(1, (Role::Task(key), None));
        agent.line(1, FromRunner::Failure { retry: true, reason: "a second answer".into() });
        assert!(storing(&agent), "a second answer was taken");
        agent.tick(started + Duration::from_secs(61));
        assert!(matches!(agent.attempts[&key].stage, Stage::Dying { report: None }), "the lease does not hold");
        std::fs::remove_dir_all(directory).unwrap();
    }

    /// A request with more than the name it must hold, a version say, is answered, refused: a task waiting for an
    /// answer gets one.
    #[tokio::test]
    async fn a_url_request_with_other_fields_is_refused_not_ignored() {
        let (mut agent, directory) = agent("urlfields");
        agent.settings.storage = signing_only();
        let inputs = vec![by_ref("rows", "s3://ostro-bucket/artifacts/n/f/7/u/1-1/return", "v7")];
        let (key, mut lines) = declaring(&mut agent, 1, &[("table", false)], inputs, true);
        for (request, kind, field) in [
            (json!({"read_url": {"input": "rows", "version_id": "v6"}}), "read_url", "input"),
            (json!({"write_url": {"output": "table", "version_id": "v6"}}), "write_url", "output"),
            (json!({"write_url": {}}), "write_url", "output"),
            (json!({"read_url": {"input": 7}}), "read_url", "input"),
        ] {
            let parsed: FromRunner = serde_json::from_str(&request.to_string()).unwrap();
            let reason = format!("a `{kind}` request holds `{field}` and nothing else");
            assert_eq!(ask(&mut agent, key, &mut lines, parsed), json!({"refused": {"reason": reason}}), "{request}");
        }
        std::fs::remove_dir_all(directory).unwrap();
    }

    /// A task that asks without reading the answers fills its connection's queue, not the agent's memory: past the
    /// queue's bound it fails as its own doing.
    #[tokio::test]
    async fn a_task_that_asks_without_reading_fails_at_the_bound() {
        let (mut agent, directory) = agent("unread");
        agent.settings.storage = signing_only();
        let (key, _unread) = declaring(&mut agent, 1, &[("table", false)], vec![], true);
        for _ in 0..PENDING_LINES {
            agent.url(key, write_url("table"));
        }
        assert!(matches!(agent.attempts[&key].stage, Stage::Running { .. }), "failed before its bound");
        agent.url(key, write_url("table"));
        let Stage::Dying { report: Some(Outcome::Failure(failed)) } = &agent.attempts[&key].stage else {
            panic!("a task that reads nothing kept asking")
        };
        let reason = format!("the task left more than {PENDING_LINES} answers unread");
        assert_eq!((failed.retry, failed.infra, failed.reason.as_str()), (false, false, reason.as_str()));
        std::fs::remove_dir_all(directory).unwrap();
    }

    /// Before `Start` the core may still hold the attempt as only assigned: a report then would be dropped and the
    /// attempt assigned again at no cost. A task that floods its queue before `Start` is refused instead, and fails as
    /// its own on `Start`. Its process is identified here; for one that is not yet, see `held`.
    #[tokio::test]
    async fn a_task_that_asks_without_reading_before_start_fails_on_start() {
        let (mut agent, directory) = agent("unreadearly");
        agent.settings.storage = signing_only();
        let (writer, _unread) = mpsc::channel(PENDING_LINES);
        let now = agent.now();
        let stage = Stage::Preparing {
            since: now,
            forked: true,
            child: None,
            process: Some(Proc { pid: 0, started: String::new(), leads_group: false }),
            writer: Some(writer),
            ready: None,
            reading: None,
        };
        let (key, attempt) = attempt(1, stage);
        agent.attempts.insert(key, attempt);
        for _ in 0..=PENDING_LINES {
            agent.url(key, write_url("table"));
        }
        let Stage::Prepared { refusal: Some(refusal), .. } = &agent.attempts[&key].stage else {
            panic!("not refused, to fail on Start")
        };
        assert_eq!((refusal.infra, refusal.reason.as_str()), (false, unread().as_str()));
        std::fs::remove_dir_all(directory).unwrap();
    }

    /// A start line that a full queue cannot take is not dropped silently: the task left its answers unread.
    #[tokio::test]
    async fn a_start_that_does_not_fit_the_queue_fails_the_task() {
        let (mut agent, directory) = agent("startfull");
        let (key, mut child, _unread) = running(&mut agent, false, "349").await;
        let Stage::Running { writer, .. } = &agent.attempts[&key].stage else { panic!("not running") };
        while writer.try_send("unread".into()).is_ok() {}
        agent.wrote(Written::Recorded(key, Ok(())));
        let failed = match &agent.attempts[&key].stage {
            Stage::Dying { report: Some(Outcome::Failure(failed)) } => {
                Some((failed.retry, failed.infra, failed.reason.clone()))
            }
            _ => None,
        };
        drop(child.kill().await);
        std::fs::remove_dir_all(directory).unwrap();
        assert_eq!(failed, Some((false, false, unread())), "a start line was dropped");
    }

    /// How a task is refused before `Start`.
    enum Refused {
        Flood,
        Closed,
        Broken,
        /// The host says its child exited before the task connected.
        Exited,
        /// A flood, and then `ready` and `broken`, which must not replace it.
        FloodThenReady,
        /// `ready`, and then a flood, which must replace it.
        ReadyThenFlood,
    }

    /// What the lookup of its process answers.
    enum Lookup {
        Finds,
        FindsNone,
        Fails,
        Late,
        /// Finds it, but only after the preparing deadline accepted the attempt without it.
        FindsAfterTheDeadline,
    }

    fn flood(agent: &mut Agent, key: Key) -> String {
        for _ in 0..=PENDING_LINES {
            agent.url(key, write_url("table"));
        }
        unread()
    }

    /// Run 1 being prepared by an agent that has storage to sign for: its child is forked and not yet identified.
    /// What the agent says to the leader comes to the receiver.
    fn forked(agent: &mut Agent, now: Instant, child: u32, writer: Option<Writer>) -> (Key, mpsc::Receiver<FromAgent>) {
        agent.settings.storage = signing_only();
        let (outbound, said) = mpsc::channel(8);
        agent.outbound = Some(outbound);
        let stage = Stage::Preparing {
            since: now,
            forked: true,
            child: Some(child),
            process: None,
            writer,
            ready: None,
            reading: None,
        };
        let (key, preparing) = attempt(1, stage);
        agent.attempts.insert(key, preparing);
        (key, said)
    }

    /// A real process, as the lookup finds it.
    async fn found(seconds: &str) -> (tokio::process::Child, std::io::Result<Option<Proc>>) {
        let child = tokio::process::Command::new("sleep").arg(seconds).kill_on_drop(true).spawn().unwrap();
        let found = procs::identify(child.id().unwrap(), None).await;
        assert!(matches!(found, Ok(Some(_))), "the lookup did not find a live child");
        (child, found)
    }

    /// A task refused while its process is not identified yet: the refusal is held, unaccepted, since a failure told
    /// then could not wait for that process to end. Once the lookup finds it, it is accepted with it and reported only
    /// after it is gone; once the lookup finds none, fails or is late, it is accepted without one, and takes the
    /// process if the late lookup still finds it before `Start`. Either way it fails as its own on `Start`, with
    /// retry: never dropped for free.
    async fn held(name: &str, refused: Refused, lookup: Lookup) {
        let (mut agent, directory) = agent(name);
        let (writer, _unread) = mpsc::channel(PENDING_LINES);
        let now = agent.now();
        let writer = (!matches!(refused, Refused::Exited)).then_some(writer);
        let (key, mut said) = forked(&mut agent, now, 4_000_003, writer);
        let reason = match refused {
            Refused::Flood => flood(&mut agent, key),
            Refused::Closed => {
                agent.process_gone(key, "its connection closed");
                "its process ended while it was prepared: its connection closed".into()
            }
            Refused::Broken => {
                agent.ready(key, Err(Refusal::of_task("its entrypoint cannot be loaded".into())));
                "its entrypoint cannot be loaded".into()
            }
            Refused::Exited => {
                agent.process_gone(key, "its process ended with exit status: 1");
                "its process ended while it was prepared: its process ended with exit status: 1".into()
            }
            Refused::FloodThenReady => {
                let reason = flood(&mut agent, key);
                agent.ready(key, Ok(()));
                agent.ready(key, Err(Refusal::of_task("its entrypoint cannot be loaded".into())));
                reason
            }
            Refused::ReadyThenFlood => {
                agent.ready(key, Ok(()));
                flood(&mut agent, key)
            }
        };
        assert!(matches!(agent.attempts[&key].stage, Stage::Preparing { .. }), "accepted with its process unknown");
        assert!(said.try_recv().is_err(), "said something with its process unknown");
        let mut child = None;
        match lookup {
            Lookup::Finds => {
                let (sleeping, found) = found("352").await;
                child = Some(sleeping);
                agent.identified(key, found);
            }
            Lookup::FindsNone => agent.identified(key, Ok(None)),
            Lookup::Fails => agent.identified(key, Err(std::io::Error::other("the process table cannot be read"))),
            Lookup::Late => agent.tick(now + agent.settings.accept),
            Lookup::FindsAfterTheDeadline => {
                agent.tick(now + agent.settings.accept);
                let (sleeping, found) = found("361").await;
                child = Some(sleeping);
                agent.identified(key, found);
            }
        }
        let accepted = said.try_recv().ok().and_then(|said| said.message);
        assert!(matches!(accepted, Some(from_agent::Message::Accepted(_))), "not accepted: {accepted:?}");
        let Stage::Prepared { process, refusal: Some(refusal), .. } = &agent.attempts[&key].stage else {
            panic!("not refused, to fail on Start")
        };
        assert_eq!(process.is_some(), child.is_some(), "the process it holds is not the one found");
        assert_eq!((refusal.retry, refusal.infra, refusal.reason.as_str()), (true, false, reason.as_str()));
        assert!(said.try_recv().is_err(), "said more than Accepted before Start");
        agent.start(key);
        let Stage::Dying { report: Some(Outcome::Failure(failed)) } = &agent.attempts[&key].stage else {
            panic!("its failure is not to be reported")
        };
        assert_eq!((failed.retry, failed.infra, failed.reason.as_str()), (true, false, reason.as_str()));
        // The report leaves only through `dead`, which runs once the process is ended and confirmed gone.
        let ended = timeout(Duration::from_secs(10), agent.ending.join_next()).await.unwrap().unwrap().unwrap();
        assert_eq!(ended, Some(key));
        let living = child.as_mut().map(|child| child.try_wait().unwrap().is_none());
        std::fs::remove_dir_all(directory).unwrap();
        assert_ne!(living, Some(true), "ended while its process lives");
    }

    #[tokio::test]
    async fn a_flood_before_its_process_is_identified_is_held_until_the_lookup_finds_it() {
        held("heldflood", Refused::Flood, Lookup::Finds).await;
    }

    #[tokio::test]
    async fn a_flood_before_its_process_is_identified_is_refused_without_one_the_lookup_does_not_find() {
        held("heldfloodnone", Refused::Flood, Lookup::FindsNone).await;
    }

    #[tokio::test]
    async fn a_flood_before_its_process_is_identified_is_refused_without_one_at_the_preparing_deadline() {
        held("heldfloodlate", Refused::Flood, Lookup::Late).await;
    }

    #[tokio::test]
    async fn a_connection_closed_before_its_process_is_identified_is_held_until_the_lookup_finds_it() {
        held("heldclosed", Refused::Closed, Lookup::Finds).await;
    }

    #[tokio::test]
    async fn a_connection_closed_before_its_process_is_identified_is_refused_without_one_the_lookup_does_not_find() {
        held("heldclosednone", Refused::Closed, Lookup::FindsNone).await;
    }

    #[tokio::test]
    async fn a_connection_closed_before_its_process_is_identified_is_refused_without_one_at_the_preparing_deadline() {
        held("heldclosedlate", Refused::Closed, Lookup::Late).await;
    }

    #[tokio::test]
    async fn a_broken_entrypoint_before_its_process_is_identified_is_held_until_the_lookup_finds_it() {
        held("heldbroken", Refused::Broken, Lookup::Finds).await;
    }

    #[tokio::test]
    async fn a_broken_entrypoint_before_its_process_is_identified_is_refused_without_one_the_lookup_does_not_find() {
        held("heldbrokennone", Refused::Broken, Lookup::FindsNone).await;
    }

    #[tokio::test]
    async fn a_broken_entrypoint_before_its_process_is_identified_is_refused_without_one_at_the_preparing_deadline() {
        held("heldbrokenlate", Refused::Broken, Lookup::Late).await;
    }

    /// An identified process refused before it connected needs no connection to be accepted: it fails on `Start`.
    #[tokio::test]
    async fn an_identified_process_that_ends_before_it_connects_is_refused_at_once() {
        let (mut agent, directory) = agent("endsunconnected");
        let process = Proc { pid: 4_000_004, started: String::new(), leads_group: false };
        let stage = Stage::Preparing {
            since: agent.now(),
            forked: true,
            child: None,
            process: Some(process),
            writer: None,
            ready: None,
            reading: None,
        };
        let (key, attempt) = attempt(1, stage);
        agent.attempts.insert(key, attempt);
        agent.process_gone(key, "its process ended with exit status: 1");
        let refused = matches!(&agent.attempts[&key].stage, Stage::Prepared { process: Some(_), refusal: Some(_), .. });
        std::fs::remove_dir_all(directory).unwrap();
        assert!(refused, "not refused with its process");
    }

    /// It is kept until a leader has settled its result, which may take as long as no leader is there.
    #[tokio::test]
    async fn an_attempt_that_is_killed_before_it_starts_keeps_no_secret() {
        let (mut agent, directory) = agent("killedsecret");
        let now = agent.now();
        let stage = Stage::Prepared { accepted: now, asked: now, process: None, writer: None, refusal: None };
        let (key, mut attempt) = attempt(1, stage);
        attempt.start = Some(ToRunner::Refused { reason: "stands for its start".into() });
        agent.attempts.insert(key, attempt);
        agent.die(key, None);
        let kept = agent.attempts[&key].start.is_some();
        std::fs::remove_dir_all(directory).unwrap();
        assert!(!kept, "what it was to be started with is kept");
    }

    #[tokio::test]
    async fn an_attempt_that_fails_when_it_is_to_start_keeps_no_secret() {
        let (mut agent, directory) = agent("failedsecret");
        let now = agent.now();
        let refusal = Some(Refusal { reason: "its process ended".into(), retry: true, infra: true });
        let stage = Stage::Prepared { accepted: now, asked: now, process: None, writer: None, refusal };
        let (key, mut attempt) = attempt(1, stage);
        attempt.start = Some(ToRunner::Refused { reason: "stands for its start".into() });
        agent.attempts.insert(key, attempt);
        agent.start(key);
        let kept = agent.attempts[&key].start.is_some();
        std::fs::remove_dir_all(directory).unwrap();
        assert!(!kept, "what it was to be started with is kept");
    }

    #[tokio::test]
    async fn a_refusal_held_while_the_lookup_fails_is_refused_without_its_process_at_once() {
        held("heldfailsflood", Refused::Flood, Lookup::Fails).await;
        held("heldfailsclosed", Refused::Closed, Lookup::Fails).await;
        held("heldfailsbroken", Refused::Broken, Lookup::Fails).await;
    }

    #[tokio::test]
    async fn a_refusal_held_without_a_connection_stays_charged_at_the_preparing_deadline() {
        held("heldexitedlate", Refused::Exited, Lookup::Late).await;
    }

    #[tokio::test]
    async fn a_refusal_held_without_a_connection_stays_charged_when_the_lookup_fails() {
        held("heldexitedfails", Refused::Exited, Lookup::Fails).await;
    }

    #[tokio::test]
    async fn a_ready_or_broken_after_a_held_refusal_keeps_the_first_reason() {
        held("heldthenready", Refused::FloodThenReady, Lookup::Finds).await;
        held("heldthenreadynone", Refused::FloodThenReady, Lookup::FindsNone).await;
    }

    #[tokio::test]
    async fn a_refusal_after_ready_survives_the_lookup_and_is_what_start_reports() {
        held("readythenheld", Refused::ReadyThenFlood, Lookup::Finds).await;
        held("readythenheldnone", Refused::ReadyThenFlood, Lookup::FindsNone).await;
    }

    #[tokio::test]
    async fn a_process_found_after_the_preparing_deadline_is_ended_before_the_failure_is_told() {
        held("foundlateflood", Refused::Flood, Lookup::FindsAfterTheDeadline).await;
        held("foundlateclosed", Refused::Closed, Lookup::FindsAfterTheDeadline).await;
        held("foundlatebroken", Refused::Broken, Lookup::FindsAfterTheDeadline).await;
        held("foundlateexited", Refused::Exited, Lookup::FindsAfterTheDeadline).await;
    }

    /// A refused attempt accepted without its process at the preparing deadline takes the process a late lookup
    /// finds, so that it is ended even when no `Start` comes.
    #[tokio::test]
    async fn a_process_found_after_the_preparing_deadline_is_ended_when_no_start_comes() {
        let (mut agent, directory) = agent("foundlatenostart");
        let (writer, _unread) = mpsc::channel(PENDING_LINES);
        let now = agent.now();
        let (key, mut said) = forked(&mut agent, now, 4_000_005, Some(writer));
        flood(&mut agent, key);
        agent.tick(now + agent.settings.accept);
        let accepted = said.try_recv().ok().and_then(|said| said.message);
        assert!(matches!(accepted, Some(from_agent::Message::Accepted(_))), "not accepted: {accepted:?}");
        let (mut child, found) = found("362").await;
        agent.identified(key, found);
        agent.tick(agent.now() + agent.settings.start);
        let ended = timeout(Duration::from_secs(10), agent.ending.join_next()).await.unwrap().unwrap().unwrap();
        let living = child.try_wait().unwrap().is_none();
        let kept = agent.attempts.contains_key(&key);
        std::fs::remove_dir_all(directory).unwrap();
        assert!(!kept, "kept with no Start");
        assert_eq!(ended, None, "something waits to be told for an attempt given up");
        assert!(said.try_recv().is_err(), "said more than Accepted with no Start");
        assert!(!living, "its process outlived the attempt");
    }

    /// A lookup that answers once its attempt is given up or ended still ends the process it finds, and tells
    /// nothing of it: an attempt abandoned by the core, one dropped at the preparing deadline, one killed.
    #[tokio::test]
    async fn a_process_found_after_its_attempt_was_given_up_or_ended_is_ended_and_nothing_is_told() {
        for (name, given_up) in [("lateabandoned", 0), ("latedropped", 1), ("latekilled", 2)] {
            let (mut agent, directory) = agent(name);
            let (outbound, mut said) = mpsc::channel(8);
            agent.outbound = Some(outbound);
            let now = agent.now();
            let stage = Stage::Preparing {
                since: now,
                forked: true,
                child: Some(4_000_006),
                process: None,
                writer: None,
                ready: None,
                reading: None,
            };
            let (key, attempt) = attempt(1, stage);
            agent.attempts.insert(key, attempt);
            match given_up {
                0 => agent.abandon(key),
                1 => agent.tick(now + agent.settings.accept),
                _ => agent.kill(key),
            }
            let (mut child, found) = found("363").await;
            agent.identified(key, found);
            let mut ended = Vec::new();
            while let Some(end) = timeout(Duration::from_secs(10), agent.ending.join_next()).await.unwrap() {
                ended.push(end.unwrap());
            }
            let living = child.try_wait().unwrap().is_none();
            std::fs::remove_dir_all(directory).unwrap();
            assert!(!living, "{name}: its process runs on");
            let told = ended.iter().filter(|end| end.is_some()).count();
            assert_eq!(told, usize::from(given_up == 2), "{name}: a report waits on the late process: {ended:?}");
            assert!(said.try_recv().is_err(), "{name}: said something");
        }
    }

    /// The agent's stop ends a process that a lookup still running finds.
    #[tokio::test]
    async fn a_process_found_while_the_agent_stops_is_ended() {
        let (mut agent, directory) = agent("foundstopping");
        let stage = Stage::Preparing {
            since: agent.now(),
            forked: true,
            child: Some(4_000_007),
            process: None,
            writer: None,
            ready: None,
            reading: None,
        };
        let (key, attempt) = attempt(1, stage);
        agent.attempts.insert(key, attempt);
        let (mut child, found) = found("364").await;
        agent.identifying.spawn(async move {
            sleep(Duration::from_millis(50)).await;
            (key, found)
        });
        timeout(Duration::from_secs(20), agent.shutdown()).await.unwrap();
        let living = child.try_wait().unwrap().is_none();
        std::fs::remove_dir_all(directory).unwrap();
        assert!(!living, "its process outlived the stop");
    }

    /// An output in storage never goes missing from a success: with no storage to ask, the attempt is the platform's
    /// failure.
    #[tokio::test]
    async fn an_answer_in_storage_on_an_agent_without_it_is_the_platforms_failure() {
        let (mut agent, directory) = agent("nostore");
        let (key, _lines) = declaring(&mut agent, 1, &[("table", false), ("return", true)], vec![], true);
        let answer = |line: &str| serde_json::from_str::<Output>(line).unwrap();
        agent.answered(
            key,
            vec![answer(r#"{"name": "return", "value": 1}"#), answer(r#"{"name": "table", "schema": {}}"#)],
        );
        let Stage::Dying { report: Some(Outcome::Failure(failed)) } = &agent.attempts[&key].stage else {
            panic!("reported a success without its output in storage")
        };
        assert_eq!((failed.retry, failed.infra), (true, true));
        assert_eq!(failed.reason, "this agent has no object storage");
        std::fs::remove_dir_all(directory).unwrap();
    }

    /// The HEAD the agent sends for an answer, through the same check and build as a real one, is made of its
    /// settings and the key it built from the assignment: nothing of the task's answer is in it.
    #[tokio::test]
    async fn the_request_for_an_output_holds_nothing_the_task_answered() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let storage = storage_at(&format!("http://{}", listener.local_addr().unwrap()));
        let heard = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buffer = [0u8; 4096];
            while !request.ends_with(b"\r\n\r\n") {
                let read = tokio::io::AsyncReadExt::read(&mut stream, &mut buffer).await.unwrap();
                request.extend_from_slice(&buffer[..read]);
            }
            let answer = "HTTP/1.1 200 OK\r\nx-amz-version-id: v1\r\netag: \"abc\"\r\ncontent-length: 3\r\n\r\n";
            tokio::io::AsyncWriteExt::write_all(&mut stream, answer.as_bytes()).await.unwrap();
            String::from_utf8(request).unwrap()
        });
        let work = proto::Work {
            namespace: "n".into(),
            flow: "f".into(),
            task: "t".into(),
            outputs: vec![proto::Declared { name: "table".into(), inline: false }],
            ..Default::default()
        };
        let values = values(&proto::Token { run: 4, task: 0, attempt: 2, nonce: 77 }, &work);
        let answer = serde_json::from_str(r#"{"name": "table", "schema": {"marker": "zq-from-the-task"}}"#).unwrap();
        let answers = check(&values, vec![answer]).unwrap();
        let Outcome::Success(success) = build(&storage, answers, SystemTime::now()).await else { panic!("not built") };
        let request = heard.await.unwrap();
        assert_eq!(request.lines().next().unwrap(), "HEAD /ostro-bucket/artifacts/n/f/4/t/2-77/table HTTP/1.1");
        let names: Vec<&str> =
            request.lines().skip(1).filter_map(|line| line.split_once(':')).map(|(name, _)| name).collect();
        assert_eq!(names, ["host", "x-amz-content-sha256", "x-amz-date", "authorization"]);
        assert!(!request.contains("zq-") && !request.contains("agent-test-secret"), "{request}");
        let stored = proto::Ref {
            uri: "s3://ostro-bucket/artifacts/n/f/4/t/2-77/table".into(),
            version_id: "v1".into(),
            checksum: "etag:abc".into(),
            size: 3,
            schema_json: r#"{"marker": "zq-from-the-task"}"#.into(),
        };
        let value = Some(proto::data::Value::Ref(stored));
        assert_eq!(success.outputs, [proto::Data { name: "table".into(), value }]);
    }

    /// The store's answers for all of an answer's outputs have one bound: past it, the platform's failure. Each answer
    /// here comes within the bound, both together do not.
    #[tokio::test]
    async fn storage_is_given_up_at_one_bound_for_all_outputs() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let storage = storage_at(&format!("http://{}", listener.local_addr().unwrap()));
        let slow = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let mut buffer = [0u8; 4096];
                    drop(tokio::io::AsyncReadExt::read(&mut stream, &mut buffer).await);
                    sleep(Duration::from_millis(300)).await;
                    let answer = "HTTP/1.1 200 OK\r\nx-amz-version-id: v1\r\netag: \"e\"\r\ncontent-length: 1\r\n\r\n";
                    drop(tokio::io::AsyncWriteExt::write_all(&mut stream, answer.as_bytes()).await);
                });
            }
        });
        let stored = |name: &str| Answer::Stored { name: name.into(), key: format!("k/{name}"), schema: "{}".into() };
        let one = build_within(Duration::from_millis(450), &storage, vec![stored("a")], SystemTime::now()).await;
        assert!(matches!(one, Outcome::Success(_)), "one answer within the bound: {one:?}");
        let started = Instant::now();
        let bound = Duration::from_millis(450);
        let outcome = build_within(bound, &storage, vec![stored("a"), stored("b")], SystemTime::now()).await;
        slow.abort();
        let Outcome::Failure(failed) = outcome else { panic!("the bound held for each output, not for all of them") };
        assert_eq!((failed.retry, failed.infra), (true, true));
        assert_eq!(failed.reason, "storage did not say what the outputs hold within 450ms");
        assert!(started.elapsed() < Duration::from_secs(2), "not given up at its bound: {:?}", started.elapsed());
    }

    /// What storage says of an output decides whose failure it is. The request holds nothing of the task's, so only
    /// "nothing there" is the task's; every other answer is the platform's and spends none of the task's retries.
    #[tokio::test]
    async fn whose_failure_a_storage_answer_is() {
        let cases = [
            ("404 Not Found", "", (false, false), "output `table` was not written"),
            ("403 Forbidden", "", (true, true), "storage cannot say what output `table` holds: it answered 403"),
            ("400 Bad Request", "", (true, true), "storage cannot say what output `table` holds: it answered 400"),
            (
                "503 Slow Down",
                "",
                (true, true),
                "storage cannot say what output `table` holds: it answered 503 (5 tries)",
            ),
            ("200 OK", "etag: \"e\"\r\n", (true, true), "storage cannot say what output `table` holds"),
        ];
        for (status, headers, expected, reason) in cases {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let storage = storage_at(&format!("http://{}", listener.local_addr().unwrap()));
            let answer = format!("HTTP/1.1 {status}\r\n{headers}content-length: 0\r\n\r\n");
            let server = tokio::spawn(async move {
                loop {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut buffer = [0u8; 4096];
                    drop(tokio::io::AsyncReadExt::read(&mut stream, &mut buffer).await);
                    drop(tokio::io::AsyncWriteExt::write_all(&mut stream, answer.as_bytes()).await);
                }
            });
            let answers = vec![Answer::Stored { name: "table".into(), key: "k".into(), schema: "{}".into() }];
            let Outcome::Failure(failed) = build(&storage, answers, SystemTime::now()).await else {
                panic!("{status}: not a failure")
            };
            server.abort();
            assert_eq!((failed.retry, failed.infra), expected, "{status}");
            assert!(failed.reason.starts_with(reason), "{status}: {}", failed.reason);
        }
    }

    /// An answer of the kind the attempt declared goes on; another fails the attempt as the task's, saying which.
    /// An inline answer under a name that was not declared goes on for the core to judge: a leader of the version
    /// before sends no declaration.
    #[test]
    fn an_answer_is_checked_against_what_the_attempt_declared() {
        let work = proto::Work {
            namespace: "n".into(),
            flow: "f".into(),
            task: "t".into(),
            outputs: vec![proto::Declared { name: "table".into(), inline: false }],
            ..Default::default()
        };
        let values = values(&proto::Token { run: 1, task: 0, attempt: 1, nonce: 1 }, &work);
        let answer = |line: &str| match serde_json::from_str::<FromRunner>(line).unwrap() {
            FromRunner::Result { outputs } => check(&values, outputs).map(|answers| answers.len()),
            _ => unreachable!(),
        };
        assert_eq!(answer(r#"{"result": {"outputs": [{"name": "table", "schema": {"t": 1}}]}}"#), Ok(1));
        assert_eq!(answer(r#"{"result": {"outputs": [{"name": "x", "value": 1}]}}"#), Ok(1));
        for (line, reason) in [
            (r#"[{"name": "table", "value": 1}]"#, "output `table` is declared by reference but was answered inline"),
            (r#"[{"name": "x", "schema": {}}]"#, "output `x` is not declared by reference but was answered so"),
            (
                r#"[{"name": "table", "schema": {}}, {"name": "table", "schema": {}}]"#,
                "output `table` is answered twice",
            ),
            (r#"[{"name": "table"}]"#, "output `table` is answered with neither a value nor a schema, or with both"),
            (
                r#"[{"name": "table", "value": 1, "schema": {}}]"#,
                "output `table` is answered with neither a value nor a schema, or with both",
            ),
        ] {
            assert_eq!(answer(&format!(r#"{{"result": {{"outputs": {line}}}}}"#)), Err(reason.to_owned()), "{line}");
        }
    }

    /// The server refuses an `Up` with more attempts than it bounds: the oldest results that fit next to the
    /// unfinished attempts are announced, and only they are sent until some are settled.
    #[tokio::test]
    async fn up_announces_the_oldest_results_that_fit_and_only_those_are_sent() {
        let (mut agent, directory) = agent("up");
        let now = Instant::now();
        // Newer results have lower run numbers, so the order is not that of the tokens.
        let total = i64::try_from(MOST_ATTEMPTS).unwrap() + 10;
        let result = proto::Result::default;
        agent.attempts.extend(
            (0..total).map(|n| attempt(total - n, Stage::Finished { sent: now, order: n as u64, result: result() })),
        );
        agent.attempts.extend([attempt(-1, Stage::Dying { report: None })]);
        let up = agent.up();
        assert_eq!(up.attempts.len(), MOST_ATTEMPTS);
        let runs: BTreeSet<i64> = up.attempts.iter().map(|a| a.token.unwrap().run).collect();
        assert!(runs.contains(&-1), "an unfinished attempt was left out");
        // Room for 1,999 results next to the unfinished one: runs 2,010 down to 12.
        assert!(runs.contains(&total) && runs.contains(&12) && !runs.contains(&11), "not the oldest results");
        let delivered = agent.delivered();
        assert!(
            !delivered.contains(&attempt(11, Stage::Dying { report: None }).0),
            "a result beyond the bound is sent"
        );
        std::fs::remove_dir_all(directory).unwrap();
    }

    /// A suspend stops the monotonic clock but not the core's: a lease that ran out meanwhile is over on waking, and
    /// the task is killed at once. A backward step of the wall clock changes nothing.
    #[tokio::test]
    async fn time_the_machine_was_suspended_counts_against_the_lease() {
        let (mut agent, directory) = agent("suspend");
        let wall = std::sync::Arc::new(std::sync::Mutex::new(SystemTime::now()));
        let read = wall.clone();
        agent.wall = Box::new(move || *read.lock().unwrap());
        agent.checked.set(((agent.wall)(), Instant::now()));
        let mut child = tokio::process::Command::new("sleep").arg("310").spawn().unwrap();
        let process = procs::identify(child.id().unwrap(), None).await.unwrap().unwrap();
        let (writer, _lines) = mpsc::channel(PENDING_LINES);
        let (key, mut running) = attempt(1, begun(&agent, process, writer, true));
        running.lease = Duration::from_secs(60);
        agent.attempts.insert(key, running);
        let dying = |agent: &Agent| matches!(agent.attempts.get(&key).unwrap().stage, Stage::Dying { report: None });

        *wall.lock().unwrap() -= Duration::from_secs(600);
        agent.check_clock();
        agent.tick(agent.now());
        assert!(!dying(&agent), "a backward step of the wall clock ended the lease");

        // Two minutes asleep: the wall clock moved on, the monotonic one did not.
        *wall.lock().unwrap() += Duration::from_secs(120);
        agent.check_clock();
        agent.tick(agent.now());
        assert!(dying(&agent), "the lease outlived a suspend longer than itself");
        let ended = timeout(Duration::from_secs(10), agent.ending.join_next()).await.unwrap();
        assert_eq!(ended.unwrap().unwrap(), Some(key));
        assert!(child.try_wait().unwrap().is_some(), "the task outlived its lease");
        std::fs::remove_dir_all(directory).unwrap();
    }

    /// A result line already read when the stop comes is heard: `select!` picks either first, so ten rounds would
    /// all but surely drop one without that.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_result_read_before_the_stop_is_kept() {
        for round in 0..10 {
            let (mut agent, directory) = agent(&format!("drain{round}"));
            let mut child = tokio::process::Command::new("sleep").arg("311").spawn().unwrap();
            let process = procs::identify(child.id().unwrap(), None).await.unwrap().unwrap();
            let (writer, _lines) = mpsc::channel(PENDING_LINES);
            let (key, running) = attempt(1, begun(&agent, process, writer, true));
            agent.attempts.insert(key, running);
            agent.conns.insert(1, (Role::Task(key), None));
            let (events, heard) = mpsc::channel(8);
            events.send(Event::Line(1, FromRunner::Result { outputs: vec![] })).await.unwrap();
            agent.run(heard, async {}).await;
            drop(child.kill().await);
            let kept = directory.join("results").join("1_0_1_1").exists();
            std::fs::remove_dir_all(directory).unwrap();
            assert!(kept, "round {round}: the result was lost to the stop");
        }
    }

    /// A slow disk is not a hung one: the stop waits for a result whose write outlasts a task's kill-after.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_stop_waits_for_a_result_whose_write_outlasts_the_kill_after() {
        let (mut agent, directory) = agent("slowdisk");
        let mut child = tokio::process::Command::new("sleep").arg("312").spawn().unwrap();
        let process = procs::identify(child.id().unwrap(), None).await.unwrap().unwrap();
        let (writer, _lines) = mpsc::channel(PENDING_LINES);
        let (key, running) = attempt(1, begun(&agent, process, writer, true));
        agent.attempts.insert(key, running);
        agent.conns.insert(1, (Role::Task(key), None));
        // The result's write blocks until the FIFO is opened for reading, ten kill-afters from now.
        let fifo = directory.join("results").join("1_0_1_1.part");
        assert!(std::process::Command::new("mkfifo").arg(&fifo).status().unwrap().success());
        let slow = agent.settings.grace * 10;
        let started = Instant::now();
        let reader = std::thread::spawn(move || {
            std::thread::sleep(slow);
            std::fs::read(fifo)
        });
        let (events, heard) = mpsc::channel(8);
        events.send(Event::Line(1, FromRunner::Result { outputs: vec![] })).await.unwrap();
        agent.run(heard, async {}).await;
        let waited = started.elapsed();
        drop(child.kill().await);
        let written = reader.join().unwrap().unwrap();
        std::fs::remove_dir_all(directory).unwrap();
        assert!(waited >= slow, "the stop gave up on the result's write after {waited:?}");
        assert!(!written.is_empty(), "the result was never written");
    }
}
