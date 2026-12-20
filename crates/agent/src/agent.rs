//! One task owns every attempt: it hears the leader and the runner, keeps the timers, and decides. Slow work (ending
//! processes, finding a process, connecting) runs in tasks of its own that report back, so a lease is never held up.
//!
//! An attempt goes Preparing (the runner forks a process and resolves its entrypoint) → Prepared (`Accepted` sent,
//! waiting for `Start`) → Running (user code runs, the lease is renewed) → Dying (its processes are ended) →
//! Finished (the result is in the spool and sent until settled). Discarded attempts and lease self-kills report
//! nothing.
//!
//! Every deadline counts time the machine spent suspended, which the monotonic clock leaves out (see
//! `check_clock`).

use std::cell::Cell;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::{Duration, SystemTime};

use ostro_proto::v2::control_client::ControlClient;
use ostro_proto::v2::{self as proto, FromAgent, ToAgent, from_agent, result::Outcome, to_agent};
use serde_json::{Value, json};
use tokio::sync::{mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, MissedTickBehavior, interval, sleep, sleep_until, timeout};
use tokio_stream::wrappers::ReceiverStream;
use tonic::Streaming;
use tonic::transport::Endpoint;
use tracing::{debug, error, info, warn};

use crate::procs::{self, Proc};
use crate::runner::{Conn, Event, FromRunner, ToRunner, Writer, line};
use crate::spool::{self, Key, Record, Spool, Write, Written, key};

/// The server refuses an `Up` with more capacity or attempts than these.
pub const MOST_CAPACITY: u32 = 1_000;
const MOST_ATTEMPTS: usize = 2 * MOST_CAPACITY as usize;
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
/// Runner connections that have not said who they are, beyond one per task the agent may hold.
const SILENT_SPARE: usize = 8;

pub struct Settings {
    /// Unique to this machine and kept across restarts of the agent on it: the core accepts a result only from the
    /// agent the attempt was assigned to, so a restarted agent needs it to deliver its spool; and a confirmed death
    /// names an identity that never comes back, so a new machine must never reuse a dead one's name.
    pub name: String,
    pub pool: String,
    pub capacity: u32,
    pub servers: Vec<String>,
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
}

struct Refusal {
    reason: String,
    retry: bool,
    /// Not the task's doing: the agent could not prepare it.
    infra: bool,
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
        ready: Option<Result<(), String>>,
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
    /// was acknowledged was. The start line goes to the task once the attempt is `recorded` on disk.
    Running {
        process: Proc,
        writer: Writer,
        started: Instant,
        ends: Instant,
        credited: Instant,
        asked: Instant,
        recorded: bool,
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
    lease: Duration,
    timeout: Option<Duration>,
    start: Option<String>,
    stage: Stage,
}

enum Role {
    /// Has not said who it is.
    New(Writer),
    Host,
    Task(Key),
}

type Attached = (mpsc::Sender<FromAgent>, Streaming<ToAgent>);

pub struct Agent {
    settings: Settings,
    /// Spool writes, done in order on a thread of their own.
    disk: mpsc::UnboundedSender<Write>,
    written: mpsc::UnboundedReceiver<Written>,
    writing: Option<std::thread::JoinHandle<()>>,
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
    /// The spool's writer ended: nothing can be recorded any more.
    writer_gone: bool,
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
        epoch: i64,
        supervised: Option<watch::Receiver<Option<u32>>>,
    ) -> std::io::Result<Self> {
        let now = Instant::now();
        // In the order of their tokens, which is about that of their runs: their own order is not kept on disk.
        let finished = results.into_iter().filter_map(|result| Some((result.token?, result))).zip(0..);
        let finished = finished.map(|((token, result), order)| {
            let stage = Stage::Finished { sent: now, order, result };
            let attempt = Attempt {
                token,
                id: String::new(),
                entrypoint: String::new(),
                lease: Duration::ZERO,
                timeout: None,
                start: None,
                stage,
            };
            (key(&token), attempt)
        });
        let attempts: HashMap<Key, Attempt> = finished.collect();
        let finishes = u64::try_from(attempts.len()).unwrap_or(u64::MAX);
        let disk = spool::writer(spool)?;
        Ok(Self {
            settings,
            disk: disk.writes,
            written: disk.written,
            writing: Some(disk.thread),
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
            writer_gone: false,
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
            Write::Finish(result) => self.wrote(Written::Finished(result)),
            Write::Unrecord(_) | Write::Forget(_) | Write::Epoch(_) => {}
        }
    }

    fn writer_ended(&mut self) {
        if !self.writer_gone {
            self.writer_gone = true;
            error!("the spool's writer ended: this agent takes no more assignments, as it cannot record a start");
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
                done = self.written.recv(), if !self.writer_gone => match done {
                    Some(done) => self.wrote(done),
                    None => self.writer_ended(),
                },
                () = wait(wake) => {}
            }
            self.tick(self.now());
        }
        // What the runner said before the stop is heard: a result already read is not lost.
        while let Ok(event) = events.try_recv() {
            self.runner(event);
        }
        self.shutdown().await;
    }

    fn connect(&self, address: String) -> JoinHandle<Result<Attached, Option<String>>> {
        let up = self.up();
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
                let mut client = ControlClient::new(channel).max_decoding_message_size(ostro_proto::MAX_MESSAGE_BYTES);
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
        proto::Up { agent: settings.name.clone(), pool: settings.pool.clone(), capacity: settings.capacity, attempts }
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
        if self.writer_gone {
            warn!(?key, "ignored an assignment: the spool's writer ended");
            return;
        }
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
        let work = assign.work.unwrap_or_default();
        let now = self.now();
        let refusal = |reason: String, retry, infra| Refusal { reason, retry, infra };
        let (id, start, refusal) = match (work.kind(), secret()) {
            (proto::Kind::Python, Ok(id)) => match start_line(&work) {
                Ok(start) => (id, Some(start), None),
                Err(reason) => (id, None, Some(refusal(reason, false, false))),
            },
            (proto::Kind::Python, Err(error)) => {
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
            Stage::Preparing { since: now, forked: false, child: None, process: None, writer: None, ready: None }
        };
        let (lease, timeout) = (ms(work.lease_ms), work.timeout_ms.map(ms));
        let entrypoint = work.entrypoint;
        self.attempts.insert(key, Attempt { token, id, entrypoint, lease, timeout, start, stage });
        self.fork_waiting();
    }

    /// Asks the runner host for the processes of attempts that wait for one.
    fn fork_waiting(&mut self) {
        let Some((_, host)) = &self.host else { return };
        for attempt in self.attempts.values_mut() {
            if let Stage::Preparing { forked: forked @ false, .. } = &mut attempt.stage {
                let fork = ToRunner::Fork { id: attempt.id.clone(), entrypoint: attempt.entrypoint.clone() };
                *forked = host.send(line(&fork)).is_ok();
            }
        }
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
                attempt.stage = Stage::Dying { report: Some(failure(refusal.retry, refusal.infra, refusal.reason)) };
                return self.end(Some(key), process, writer);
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
        };
        self.write(Write::Record(Record { key, process }));
    }

    fn wrote(&mut self, done: Written) {
        match done {
            Written::Recorded(key, recorded) => {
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
                        // A closed connection shows up as the process's end.
                        if let Some(start) = attempt.start.take() {
                            drop(writer.send(start));
                        }
                    }
                    Err(error) => {
                        error!(?key, "cannot record the attempt, so it does not start: {error}");
                        self.die(key, Some(failure(true, true, format!("the agent cannot record it: {error}"))));
                    }
                }
            }
            Written::Finished(result) => {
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
            (Role::New(_), FromRunner::Host {}) => {
                if !self.may_host(pid) {
                    warn!(?pid, "refused a runner host that is not the one this agent runs");
                    self.conns.remove(&conn);
                    return;
                }
                let Some((Role::New(writer), _)) = self.conns.insert(conn, (Role::Host, pid)) else { return };
                info!(?pid, "the runner host connected");
                self.had_host = pid.or(Some(0));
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
            (&Role::Task(key), FromRunner::Broken { reason }) => self.ready(key, Err(reason)),
            (&Role::Task(key), FromRunner::Result { outputs }) => {
                if matches!(self.attempts.get(&key).map(|a| &a.stage), Some(Stage::Running { recorded: true, .. })) {
                    let outputs = outputs.into_iter().map(|output| proto::Data {
                        name: output.name,
                        value: Some(proto::data::Value::InlineJson(output.value.get().to_owned())),
                    });
                    self.die(key, Some(Outcome::Success(proto::Success { outputs: outputs.collect() })));
                }
            }
            (&Role::Task(key), FromRunner::Failure { retry, reason }) => {
                if matches!(self.attempts.get(&key).map(|a| &a.stage), Some(Stage::Running { recorded: true, .. })) {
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

    fn ready(&mut self, key: Key, ready: Result<(), String>) {
        if let Some(Attempt { stage: Stage::Preparing { ready: slot @ None, .. }, .. }) = self.attempts.get_mut(&key) {
            *slot = Some(ready);
            self.prepared(key);
        }
    }

    /// A process table that cannot be read proves nothing: the attempt then waits for its preparing deadline.
    fn identified(&mut self, key: Key, process: std::io::Result<Option<Proc>>) {
        let Some(Attempt { stage: Stage::Preparing { process: slot @ None, .. }, .. }) = self.attempts.get_mut(&key)
        else {
            return;
        };
        match process {
            Ok(Some(process)) => {
                *slot = Some(process);
                self.prepared(key);
            }
            Ok(None) => self.refuse(key, "its process was not found when looked up".into()),
            Err(error) => error!(?key, "cannot look up its process: {error}"),
        }
    }

    /// Once the process is known, connected and ready (or broken), the attempt is accepted.
    fn prepared(&mut self, key: Key) {
        let now = self.now();
        let Some(attempt) = self.attempts.get_mut(&key) else { return };
        if !matches!(&attempt.stage, Stage::Preparing { process: Some(_), writer: Some(_), ready: Some(_), .. }) {
            return;
        }
        let Stage::Preparing { process, writer, ready: Some(ready), .. } =
            std::mem::replace(&mut attempt.stage, Stage::Dying { report: None })
        else {
            return;
        };
        // An entrypoint that cannot be loaded fails like a task, on `Start`: dropping the attempt instead would have
        // it assigned again and again at no cost to its retries.
        let refusal = ready.err().map(|reason| Refusal { reason, retry: true, infra: false });
        attempt.stage = Stage::Prepared { accepted: now, asked: now, process, writer, refusal };
        let token = attempt.token;
        self.say(from_agent::Message::Accepted(token));
    }

    /// Its own process ended, or was not ready in time, before `Start`. Code of the flow already runs while an
    /// attempt is prepared (imports, at-fork hooks), so this is the task's failure, told on `Start` like an entrypoint
    /// that cannot be loaded: dropping it would have it assigned again and again at no cost to its retries. Its process
    /// stays in the stage, so that the failure is reported only once the process and all it started are gone: `start`
    /// ends it, or `discard` if no `Start` comes.
    fn refuse(&mut self, key: Key, reason: String) {
        let now = self.now();
        let Some(attempt) = self.attempts.get_mut(&key) else { return };
        let refusal = Some(Refusal { reason, retry: true, infra: false });
        match &mut attempt.stage {
            Stage::Preparing { process, writer, .. } => {
                let (process, writer) = (process.take(), writer.take());
                attempt.stage = Stage::Prepared { accepted: now, asked: now, process, writer, refusal };
                let token = attempt.token;
                self.say(from_agent::Message::Accepted(token));
            }
            // A refusal it already has, such as a broken entrypoint, is the better reason.
            Stage::Prepared { refusal: slot @ None, .. } => *slot = refusal,
            _ => return,
        }
        info!(?key, "it fails on Start: its process ended or was not ready while it was prepared");
    }

    /// Its process ended by itself.
    fn process_gone(&mut self, key: Key, why: &str) {
        match self.attempts.get(&key).map(|attempt| &attempt.stage) {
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
        let (process, writer) = match std::mem::replace(&mut attempt.stage, Stage::Dying { report }) {
            Stage::Preparing { process, writer, .. } | Stage::Prepared { process, writer, .. } => (process, writer),
            Stage::Running { process, writer, .. } => (Some(process), Some(writer)),
            other => {
                attempt.stage = other;
                return;
            }
        };
        self.unanswered.retain(|_, (renewed, _)| *renewed != key);
        self.end(Some(key), process, writer);
    }

    /// Forgets a prepared attempt the core gave up, or that never had a process, and ends its process.
    fn discard(&mut self, key: Key, why: &str) {
        let Some(attempt) = self.attempts.remove(&key) else { return };
        info!(?key, "discarded: {why}");
        self.forget(key);
        if let Stage::Preparing { process, writer, .. } | Stage::Prepared { process, writer, .. } = attempt.stage {
            self.end(None, process, writer);
        }
    }

    /// Ends the process and all it started. The connection stays open until then: a task process exits when it
    /// closes, and what it started would no longer hang together.
    fn end(&mut self, key: Option<Key>, process: Option<Proc>, writer: Option<Writer>) {
        let grace = self.settings.grace;
        self.ending.spawn(async move {
            if let Some(process) = process {
                while let Err(error) = procs::end(std::slice::from_ref(&process), grace).await {
                    error!("cannot end process {}: {error}", process.pid);
                    sleep(Duration::from_secs(1)).await;
                }
            }
            drop(writer);
            key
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
            Stage::Running { started, ends, credited, asked, recorded, .. } => {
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
                let timeout = attempt.timeout.map(|timeout| *started + timeout);
                Some(next.min(*ends).min(timeout.unwrap_or(*ends)))
            }
            Stage::Dying { .. } => None,
            Stage::Finished { sent, .. } => Some(*sent + resend),
        }
    }

    fn next_due(&self) -> Option<Instant> {
        self.attempts.values().filter_map(|attempt| self.due(attempt)).min()
    }

    fn tick(&mut self, now: Instant) {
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
            match &mut attempt.stage {
                Stage::Preparing { process: Some(_), .. } => {
                    self.refuse(key, format!("it was not ready in {} ms", accept.as_millis()));
                }
                // No process of it was identified: none was forked, its lookup failed or is pending, or the host
                // said nothing. The agent can neither end nor confirm such a process, and its own failure to find one
                // is not the task's doing.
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
                Stage::Running { started, .. } if attempt.timeout.is_some_and(|timeout| now >= *started + timeout) => {
                    warn!(?key, "it ran out of time: killing it");
                    let limit = attempt.timeout.map_or(0, |timeout| timeout.as_millis());
                    self.die(key, Some(failure(true, false, format!("it ran out of time: {limit} ms"))));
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
            self.end(None, ended.0, ended.1);
        }
        // An attempt that already had its answer is spooled once its processes are dead.
        while let Some(ended) = self.ending.join_next().await {
            if let Ok(Some(key)) = ended {
                self.dead(key);
            }
        }
        // The writer ends once every write asked for is done, unless the disk hangs. Its bound is its own, not the
        // tasks' kill-after: a short kill-after would otherwise lose a result to a write that is merely slow. What it
        // has not written is recovered from what it has: a result not written leaves its record, so the next agent
        // reports a failure for an attempt whose result was never sent.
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

/// 128 bits from the operating system, as hex.
fn secret() -> std::io::Result<String> {
    let mut bytes = [0u8; 16];
    std::io::Read::read_exact(&mut std::fs::File::open("/dev/urandom")?, &mut bytes)?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// Takes as long whatever the content, so a guess learns nothing from the time it took.
fn same(secret: &str, guess: &str) -> bool {
    let differ = secret.bytes().zip(guess.bytes()).fold(0u8, |differ, (a, b)| std::hint::black_box(differ | (a ^ b)));
    !secret.is_empty() && secret.len() == guess.len() && differ == 0
}

/// What the task process gets on `start`. An input or the params that are not JSON make the attempt fail on
/// `Start` instead.
fn start_line(work: &proto::Work) -> Result<String, String> {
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
    Ok(line(&ToRunner::Start {
        inputs: inputs.collect::<Result<_, String>>()?,
        params,
        partition: work.partition.clone(),
        attempt: work.attempt,
        idempotency_key: work.idempotency_key.clone(),
    }))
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
        let attempt = Attempt {
            token,
            id: String::new(),
            entrypoint: String::new(),
            lease: Duration::ZERO,
            timeout: None,
            start: None,
            stage,
        };
        (key(&token), attempt)
    }

    fn settings() -> Settings {
        Settings {
            name: "a".into(),
            pool: "p".into(),
            capacity: 1,
            servers: vec![],
            again: Duration::from_secs(3),
            accept: Duration::from_secs(8),
            start: Duration::from_secs(10),
            resend: Duration::from_secs(5),
            grace: Duration::from_millis(100),
            disk_wait: Duration::from_secs(10),
        }
    }

    fn agent(name: &str) -> (Agent, std::path::PathBuf) {
        let directory = std::env::temp_dir().join(format!("ostro-agent-{name}-{}", std::process::id()));
        drop(std::fs::remove_dir_all(&directory));
        let (spool, _) = Spool::open(&directory).unwrap();
        (Agent::new(settings(), spool, vec![], 0, None).unwrap(), directory)
    }

    /// A wall clock the test moves.
    fn fake_wall(agent: &mut Agent) -> std::sync::Arc<std::sync::Mutex<SystemTime>> {
        let wall = std::sync::Arc::new(std::sync::Mutex::new(SystemTime::now()));
        let read = wall.clone();
        agent.wall = Box::new(move || *read.lock().unwrap());
        agent.checked.set(((agent.wall)(), Instant::now()));
        wall
    }

    /// A `sleep` running under a 60 s lease, its record written or not, with its start line still to send.
    async fn running(
        agent: &mut Agent,
        recorded: bool,
        seconds: &str,
    ) -> (Key, tokio::process::Child, mpsc::UnboundedReceiver<String>) {
        let child = tokio::process::Command::new("sleep").arg(seconds).spawn().unwrap();
        let process = procs::identify(child.id().unwrap(), None).await.unwrap().unwrap();
        let (writer, lines) = mpsc::unbounded_channel();
        let now = agent.now();
        let ends = now + Duration::from_secs(60);
        let stage = Stage::Running { process, writer, started: now, ends, credited: now, asked: now, recorded };
        let (key, mut attempt) = attempt(1, stage);
        attempt.lease = Duration::from_secs(60);
        attempt.start = Some("start".into());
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
        let (writer, _lines) = mpsc::unbounded_channel();
        let now = agent.now();
        let ends = now + Duration::from_secs(60);
        let stage = Stage::Running { process, writer, started: now, ends, credited: now, asked: now, recorded: true };
        let (key, mut running) = attempt(1, stage);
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
            let (writer, _lines) = mpsc::unbounded_channel();
            let now = agent.now();
            let ends = now + Duration::from_secs(60);
            let stage =
                Stage::Running { process, writer, started: now, ends, credited: now, asked: now, recorded: true };
            let (key, running) = attempt(1, stage);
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
        let (writer, _lines) = mpsc::unbounded_channel();
        let now = agent.now();
        let ends = now + Duration::from_secs(60);
        let stage = Stage::Running { process, writer, started: now, ends, credited: now, asked: now, recorded: true };
        let (key, running) = attempt(1, stage);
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
