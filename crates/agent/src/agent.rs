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
    /// A prepared attempt with no `Start` this long after `Accepted` was sent is discarded. The core gives up on it
    /// after as long.
    pub accept: Duration,
    /// How often a result is sent again until it is settled.
    pub resend: Duration,
    /// How long a task's processes get between the soft signal and the kill.
    pub grace: Duration,
}

struct Refusal {
    reason: String,
    retry: bool,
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
    lost: Duration,
    /// The wall clock, replaceable in tests.
    wall: Box<dyn Fn() -> SystemTime + Send>,
    /// Both clocks at the latest check.
    checked: (SystemTime, Instant),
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
    identifying: JoinSet<(Key, Option<Proc>)>,
}

fn finished(stage: &Stage) -> bool {
    matches!(stage, Stage::Finished { .. })
}

fn ms(value: i64) -> Duration {
    Duration::from_millis(u64::try_from(value).unwrap_or(0))
}

fn failure(retry: bool) -> Outcome {
    Outcome::Failure(proto::Failure { retry })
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
            lost: Duration::ZERO,
            wall: Box::new(SystemTime::now),
            checked: (SystemTime::now(), now),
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
        })
    }

    /// The monotonic clock, plus the time it left out.
    fn now(&self) -> Instant {
        Instant::now() + self.lost
    }

    /// When the timer must fire for one of the agent's instants.
    fn real(&self, instant: Instant) -> Instant {
        instant.checked_sub(self.lost).unwrap_or_else(Instant::now)
    }

    /// The monotonic clock stops while the machine is suspended, and the core's does not: what the wall clock
    /// counted beyond it is added to every deadline. A forward step of the wall clock (a correction, or somebody
    /// setting it) is taken the same way and only makes the agent kill early, which is safe; a backward step is
    /// ignored.
    fn check_clock(&mut self) {
        let (wall, mono) = ((self.wall)(), Instant::now());
        let walked = wall.duration_since(self.checked.0).unwrap_or_default();
        let counted = mono.saturating_duration_since(self.checked.1);
        if let Some(excess) = walked.checked_sub(counted).filter(|excess| *excess > JITTER) {
            warn!(seconds = excess.as_secs_f64(), "the machine was suspended, or its clock stepped: counted as passed");
            self.lost += excess;
        }
        self.checked = (wall, mono);
    }

    fn write(&self, write: Write) {
        // The writer ends only with the agent.
        drop(self.disk.send(write));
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
            let wake = self.next_due().into_iter().chain(inbound.is_none().then_some(retry_at)).min();
            let wake = wake.map(|wake| self.real(wake));
            tokio::select! {
                () = &mut stop => break,
                _ = clock.tick() => self.check_clock(),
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
                Some(done) = self.written.recv() => self.wrote(done),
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
                Stage::Running { .. } => self.renew(key, now),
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
        let work = assign.work.unwrap_or_default();
        let now = self.now();
        let refusal = |reason: String, retry| Refusal { reason, retry };
        let (id, start, refusal) = match (work.kind(), secret()) {
            (proto::Kind::Python, Ok(id)) => match start_line(&work) {
                Ok(start) => (id, Some(start), None),
                Err(reason) => (id, None, Some(refusal(reason, false))),
            },
            (proto::Kind::Python, Err(error)) => {
                (String::new(), None, Some(refusal(format!("no random id for it: {error}"), true)))
            }
            (kind, _) => {
                (String::new(), None, Some(refusal(format!("tasks of kind {kind:?} are not run by this agent"), false)))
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
        if now >= accepted + self.settings.accept {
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
                Err((Refusal { reason: "it was never prepared".into(), retry: true }, process, writer))
            }
        };
        let (process, writer) = match ready {
            Ok(ready) => ready,
            Err((refusal, process, writer)) => {
                warn!(?key, "the attempt fails: {}", refusal.reason);
                attempt.stage = Stage::Dying { report: Some(failure(refusal.retry)) };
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
                        self.die(key, Some(failure(true)));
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
            Some(_) => {}
            None => self.forget(key),
        }
    }

    fn kill(&mut self, key: Key) {
        match self.attempts.get(&key).map(|attempt| &attempt.stage) {
            Some(Stage::Preparing { .. } | Stage::Prepared { .. } | Stage::Running { .. }) => {
                info!(?key, "killed on the core's order");
                self.die(key, Some(failure(false)));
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
                    self.identifying.spawn(async move { (key, identify.await.ok().flatten()) });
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
                    info!(?key, retry, "the task failed: {reason}");
                    self.die(key, Some(failure(retry)));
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

    fn identified(&mut self, key: Key, process: Option<Proc>) {
        let Some(Attempt { stage: Stage::Preparing { process: slot @ None, .. }, .. }) = self.attempts.get_mut(&key)
        else {
            return;
        };
        match process {
            Some(process) => {
                *slot = Some(process);
                self.prepared(key);
            }
            None => self.discard(key, "its process is gone"),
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
        let refusal = ready.err().map(|reason| Refusal { reason, retry: true });
        attempt.stage = Stage::Prepared { accepted: now, asked: now, process, writer, refusal };
        let token = attempt.token;
        self.say(from_agent::Message::Accepted(token));
    }

    /// Its process ended by itself.
    fn process_gone(&mut self, key: Key, why: &str) {
        match self.attempts.get(&key).map(|attempt| &attempt.stage) {
            Some(Stage::Preparing { .. } | Stage::Prepared { .. }) => self.discard(key, why),
            Some(Stage::Running { .. }) => {
                warn!(?key, "the task ended without a result: {why}");
                self.die(key, Some(failure(true)));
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

    /// Forgets a prepared attempt, which never ran user code, and ends its process.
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
        let Settings { again, accept, resend, .. } = self.settings;
        match &attempt.stage {
            Stage::Preparing { since, .. } => Some(*since + accept),
            Stage::Prepared { accepted, asked, .. } => Some((*asked + again).min(*accepted + accept)),
            Stage::Running { started, ends, credited, asked, .. } => {
                let quarter = attempt.lease / 4;
                let renew = if credited < asked { *asked + quarter.min(again) } else { *asked + quarter };
                let timeout = attempt.timeout.map(|timeout| *started + timeout);
                Some(renew.min(*ends).min(timeout.unwrap_or(*ends)))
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
        let Settings { again, accept, .. } = self.settings;
        let delivered = self.delivered();
        for key in due {
            let Some(attempt) = self.attempts.get_mut(&key) else { continue };
            match &mut attempt.stage {
                Stage::Preparing { .. } => self.discard(key, "it was not prepared in time"),
                Stage::Prepared { accepted, .. } if now >= *accepted + accept => self.discard(key, "no Start came"),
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
                    self.die(key, Some(failure(true)));
                }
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
        // The writer ends once every write asked for is done.
        let Self { disk, writing, .. } = self;
        drop(disk);
        if let Some(writing) = writing
            && !matches!(tokio::task::spawn_blocking(move || writing.join()).await, Ok(Ok(())))
        {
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
            accept: Duration::from_secs(10),
            resend: Duration::from_secs(5),
            grace: Duration::from_millis(100),
        }
    }

    fn agent(name: &str) -> (Agent, std::path::PathBuf) {
        let directory = std::env::temp_dir().join(format!("ostro-agent-{name}-{}", std::process::id()));
        drop(std::fs::remove_dir_all(&directory));
        let (spool, _) = Spool::open(&directory).unwrap();
        (Agent::new(settings(), spool, vec![], 0, None).unwrap(), directory)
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
        agent.checked = ((agent.wall)(), Instant::now());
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
}
