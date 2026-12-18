//! Talks to the active core, keeps its tasks alive while it is away, and stops them when it has been away too long.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use ostro_proto::control_client::ControlClient;
use ostro_proto::{Failed, Finished, FromAgent, Gone, Heartbeat, Hello, Start, Started, ToAgent};
use ostro_proto::{MAX_MESSAGE_BYTES, finished::Outcome, from_agent, to_agent};
use prost::Message as _;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior, interval, sleep, timeout};
use tokio_stream::wrappers::ReceiverStream;
use tonic::Streaming;
use tonic::transport::Endpoint;
use tracing::{error, info, warn};

use crate::execute::{Executor, Report};
use crate::spool::{Spool, lost};

const HEARTBEAT: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// The wait before the first try to connect. It doubles with every failure in a row, up to `RECONNECT_MAX`.
const RECONNECT: Duration = Duration::from_millis(200);
/// Every server refuses during a takeover; a longer wait would hold up new tasks after it by as much.
const RECONNECT_MAX: Duration = Duration::from_secs(1);
/// A result that the core has not answered is sent again after this. On a live connection, only a full queue loses one.
const RESEND_AFTER: Duration = Duration::from_secs(30);
/// Duplicates of a start only arrive shortly after it.
const REMEMBERED_STARTS: usize = 100_000;
/// What a message adds to the result in it.
const ENVELOPE_BYTES: usize = 1024;

pub struct Config {
    pub servers: Vec<String>,
    pub name: String,
    pub group: String,
    pub capacity: u32,
    /// Tasks are stopped this long after the last heartbeat that the core confirmed. The core waits 2 minutes longer
    /// than the default before it starts them elsewhere, so this may be shorter but never longer.
    pub stop_after: Duration,
}

pub const LONGEST_STOP_AFTER: Duration = Duration::from_secs(600);

struct Running {
    started: Started,
    /// The task's code has started. The core hears it again after every new connection, because the message may have
    /// gone to a connection that was already dead.
    begun: bool,
    /// Taken when the attempt has been told to stop.
    stop: Option<oneshot::Sender<()>>,
}

type Connection = (mpsc::Sender<FromAgent>, Streaming<ToAgent>);

pub struct Agent {
    config: Config,
    executor: Arc<Executor>,
    spool: Spool,
    running: HashMap<i64, Running>,
    seen: BTreeSet<i64>,
    seq: u64,
    sent: VecDeque<(u64, Instant)>,
    /// When the last heartbeat that the core confirmed was sent.
    proven: Instant,
    /// When the current connection was made. A core gets as long to answer it as any other, whatever came before.
    connected_at: Instant,
    outbound: Option<mpsc::Sender<FromAgent>>,
    /// When each held result was last sent.
    offered: HashMap<i64, Instant>,
    reports: mpsc::Sender<(i64, Report)>,
    /// Attempts whose code has started. Unbounded, because the sender must not wait, and it is one message per attempt.
    begins: mpsc::UnboundedSender<i64>,
}

impl Agent {
    pub async fn run(config: Config, executor: Executor, spool: Spool) -> anyhow::Result<()> {
        let (mut agent, mut finished, mut begun) = Self::new(config, executor, spool);
        let mut beat = interval(HEARTBEAT);
        beat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let (mut next_server, mut failures) = (0, 0);
        let mut connecting = agent.connect(next_server, RECONNECT);
        let mut inbound: Option<Streaming<ToAgent>> = None;
        loop {
            tokio::select! {
                connection = &mut connecting, if inbound.is_none() => match connection.context("connection task")? {
                    Ok((outbound, stream)) => {
                        (inbound, failures) = (Some(stream), 0);
                        agent.connected(outbound);
                    }
                    Err(reason) => {
                        warn!("{reason:#}");
                        (next_server, failures) = (next_server + 1, failures + 1);
                        connecting = agent.connect(next_server, backoff(failures));
                    }
                },
                message = next(&mut inbound) => match message {
                    Some(message) => agent.receive(message),
                    None => {
                        info!("the core is gone, looking for the next one");
                        (inbound, agent.outbound) = (None, None);
                        connecting = agent.connect(next_server, RECONNECT);
                    }
                },
                Some((attempt, report)) = finished.recv() => agent.finish(attempt, report),
                Some(attempt) = begun.recv() => agent.begun(attempt),
                _ = beat.tick() => {
                    agent.enforce_deadline();
                    if inbound.is_some() && !agent.beat() {
                        warn!("the core does not answer, looking for another one");
                        (inbound, agent.outbound) = (None, None);
                        next_server += 1;
                        connecting = agent.connect(next_server, RECONNECT);
                    }
                }
            }
        }
    }

    fn new(
        config: Config,
        executor: Executor,
        spool: Spool,
    ) -> (Self, mpsc::Receiver<(i64, Report)>, mpsc::UnboundedReceiver<i64>) {
        let (reports, finished) = mpsc::channel(1024);
        let (begins, begun) = mpsc::unbounded_channel();
        let agent = Self {
            config,
            executor: Arc::new(executor),
            spool,
            running: HashMap::new(),
            seen: BTreeSet::new(),
            seq: 0,
            sent: VecDeque::new(),
            proven: Instant::now(),
            connected_at: Instant::now(),
            outbound: None,
            offered: HashMap::new(),
            reports,
            begins,
        };
        (agent, finished, begun)
    }

    /// On a live connection, every `HEARTBEAT`. Returns false if the core has stopped answering.
    fn beat(&mut self) -> bool {
        if self.proven.elapsed() > 3 * HEARTBEAT && self.connected_at.elapsed() > 3 * HEARTBEAT {
            return false;
        }
        let seq = self.stamp();
        self.say(from_agent::Message::Heartbeat(Heartbeat { seq }));
        self.repeat_results(false);
        true
    }

    fn connected(&mut self, outbound: mpsc::Sender<FromAgent>) {
        self.outbound = Some(outbound);
        self.connected_at = Instant::now();
        self.repeat_results(true);
        self.report_predecessors();
        self.repeat_starts();
    }

    /// Tries one server. Which attempts are known here is only right at this moment, so each try gets a new `Hello`.
    fn connect(&mut self, number: usize, delay: Duration) -> JoinHandle<anyhow::Result<Connection>> {
        let servers = &self.config.servers;
        let server = number.checked_rem(servers.len()).and_then(|number| servers.get(number)).cloned();
        let hello = from_agent::Message::Hello(self.hello());
        tokio::spawn(async move {
            sleep(delay).await;
            let server = server.context("no server to connect to")?;
            let (outbound, messages) = mpsc::channel(10_000);
            outbound.try_send(FromAgent { message: Some(hello) })?;
            let attach = async {
                let endpoint = Endpoint::from_shared(server.clone())?.http2_keep_alive_interval(HEARTBEAT);
                let mut client =
                    ControlClient::new(endpoint.connect().await?).max_decoding_message_size(MAX_MESSAGE_BYTES);
                anyhow::Ok(client.attach(ReceiverStream::new(messages)).await?.into_inner())
            };
            let inbound = timeout(CONNECT_TIMEOUT, attach).await.context("timeout").flatten();
            Ok((outbound, inbound.with_context(|| server.clone())?))
        })
    }

    fn hello(&mut self) -> Hello {
        Hello {
            worker: self.config.name.clone(),
            group: self.config.group.clone(),
            capacity: self.config.capacity,
            seq: self.stamp(),
            known: self.running.keys().copied().chain(self.spool.held().map(|result| result.attempt)).collect(),
        }
    }

    fn stamp(&mut self) -> u64 {
        self.seq += 1;
        self.sent.push_back((self.seq, Instant::now()));
        self.forget_old_beats();
        self.seq
    }

    /// They are past the deadline: a start based on them is refused, and so is one based on nothing.
    fn forget_old_beats(&mut self) {
        while self.sent.front().is_some_and(|(_, at)| at.elapsed() > self.config.stop_after) {
            self.sent.pop_front();
        }
    }

    /// Never waits. What is lost with a full or broken connection is repeated later.
    fn say(&self, message: from_agent::Message) {
        if let Some(outbound) = &self.outbound {
            drop(outbound.try_send(FromAgent { message: Some(message) }));
        }
    }

    /// `all` after a new connection or when the core asks; otherwise only those not sent for a while.
    fn repeat_results(&mut self, all: bool) {
        let now = Instant::now();
        for result in self.spool.held() {
            let offered = self.offered.entry(result.attempt).or_insert(now);
            if all || offered.elapsed() > RESEND_AFTER {
                *offered = now;
                if let Some(outbound) = &self.outbound {
                    drop(outbound.try_send(FromAgent { message: Some(from_agent::Message::Finished(result.clone())) }));
                }
            }
        }
    }

    fn repeat_starts(&self) {
        for running in self.running.values().filter(|running| running.begun) {
            self.say(from_agent::Message::Started(running.started));
        }
    }

    fn begun(&mut self, attempt: i64) {
        if let Some(running) = self.running.get_mut(&attempt) {
            running.begun = true;
            let started = running.started;
            self.say(from_agent::Message::Started(started));
        }
    }

    /// After the results they left behind, or those would come too late. Saying it again does no harm.
    fn report_predecessors(&self) {
        for worker in self.spool.predecessors() {
            self.say(from_agent::Message::Gone(Gone { worker: worker.clone() }));
        }
    }

    fn receive(&mut self, message: ToAgent) {
        match message.message {
            Some(to_agent::Message::Start(start)) => self.start(start),
            Some(to_agent::Message::Stop(stop)) => {
                self.seen.insert(stop.attempt);
                self.stop(stop.attempt);
            }
            Some(to_agent::Message::Accepted(answer)) => self.forget(answer.attempt),
            Some(to_agent::Message::Rejected(answer)) => {
                warn!(attempt = answer.attempt, "the core did not need this result");
                self.forget(answer.attempt);
            }
            Some(to_agent::Message::Heard(heard)) => self.heard(heard.seq),
            Some(to_agent::Message::Reconnect(_)) => {
                let hello = self.hello();
                self.say(from_agent::Message::Hello(hello));
                self.repeat_results(true);
                self.repeat_starts();
            }
            None => {}
        }
    }

    fn heard(&mut self, seq: u64) {
        if let Some(&(_, at)) = self.sent.iter().find(|(sent, _)| *sent == seq) {
            self.proven = self.proven.max(at);
        }
        self.forget_old_beats();
    }

    fn forget(&mut self, attempt: i64) {
        self.spool.forget(attempt);
        self.offered.remove(&attempt);
    }

    fn start(&mut self, start: Start) {
        let started = Started { key: start.key, attempt: start.attempt };
        if !self.seen.insert(start.attempt) {
            if self.running.get(&start.attempt).is_some_and(|running| running.begun) {
                self.say(from_agent::Message::Started(started)); // it may have been lost
            }
            return;
        }
        if self.seen.len() > REMEMBERED_STARTS {
            self.seen.pop_first();
        }
        self.heard(start.heard);
        // Counted from the confirmed heartbeat and not from now: this message may have been on its way for long.
        let baseline = self.sent.iter().find(|(seq, _)| *seq == start.heard).map(|(_, at)| *at);
        if baseline.is_none_or(|at| at.elapsed() >= self.config.stop_after) {
            warn!(attempt = start.attempt, "refused a start that came too late");
            return self.hand_in(lost(&started));
        }
        if let Err(error) = self.spool.start(&started) {
            warn!(attempt = start.attempt, "cannot start: {error}");
            return self.hand_in(lost(&started));
        }
        let (stop, stopped) = oneshot::channel();
        self.running.insert(start.attempt, Running { started, begun: false, stop: Some(stop) });
        let (executor, reports, begins) = (self.executor.clone(), self.reports.clone(), self.begins.clone());
        tokio::spawn(async move {
            let attempt = start.attempt;
            // Through the agent's loop, which knows the connection of the moment.
            let begin = move || _ = begins.send(attempt);
            let report = executor.run(start, begin, stopped).await;
            drop(reports.send((attempt, report)).await);
        });
    }

    fn stop(&mut self, attempt: i64) {
        if let Some(stop) = self.running.get_mut(&attempt).and_then(|running| running.stop.take()) {
            stop.send(()).ok(); // it may have finished by itself just now
        }
    }

    fn enforce_deadline(&mut self) {
        if self.proven.elapsed() < self.config.stop_after || self.running.is_empty() {
            return;
        }
        warn!(tasks = self.running.len(), "no core for too long: stopping all tasks");
        for attempt in self.running.keys().copied().collect::<Vec<_>>() {
            self.stop(attempt);
        }
    }

    /// Called when the attempt's process is gone.
    fn finish(&mut self, attempt: i64, report: Report) {
        if let Some(running) = self.running.remove(&attempt) {
            let Started { key, attempt } = running.started;
            let result = Finished { key, attempt, outcome: Some(report.outcome), xcoms: report.xcoms };
            self.hand_in(sendable(result));
        }
    }

    fn hand_in(&mut self, result: Finished) {
        self.spool.finish(result.clone());
        self.offered.insert(result.attempt, Instant::now());
        self.say(from_agent::Message::Finished(result));
    }
}

/// How long to wait before the next try to connect, after this many failures in a row.
fn backoff(failures: u32) -> Duration {
    RECONNECT.saturating_mul(1 << failures.min(8)).min(RECONNECT_MAX)
}

/// The server cuts the connection when a message is too large. The result stays on disk until it is accepted, so that
/// would happen again and again.
fn sendable(result: Finished) -> Finished {
    if result.encoded_len() <= MAX_MESSAGE_BYTES - ENVELOPE_BYTES {
        return result;
    }
    error!(attempt = result.attempt, "the result is too large to be sent: the attempt counts as failed");
    Finished { outcome: Some(Outcome::Failed(Failed { retry: true, delay_ms: None })), xcoms: Vec::new(), ..result }
}

async fn next(inbound: &mut Option<Streaming<ToAgent>>) -> Option<ToAgent> {
    match inbound {
        Some(stream) => stream.message().await.unwrap_or_else(|status| {
            warn!("the connection failed: {status}");
            None
        }),
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::facade::Facade;
    use crate::facade::replay::call;
    use crate::testing::{Core, Link};
    use ostro_proto::{Heard, Run, TaskKey};
    use std::path::PathBuf;

    /// An agent that runs tasks with a fake host, connected to a fake core.
    struct Rig {
        core: Core,
        host: crate::host::Fake,
        facade: Arc<crate::facade::Facade>,
        directory: PathBuf,
    }

    impl Drop for Rig {
        fn drop(&mut self) {
            drop(std::fs::remove_dir_all(&self.directory));
        }
    }

    async fn rig(name: &str) -> Rig {
        let core = Core::start().await;
        let directory = std::env::temp_dir().join(format!("ostro-agent-{name}-{}", std::process::id()));
        drop(std::fs::remove_dir_all(&directory));
        let (host, fake) = crate::host::Fake::start().await;
        let facade = Facade::start(std::slice::from_ref(&core.address)).await.unwrap().0;
        let executor = Executor::Python { host, facade: facade.clone(), logs: directory.join("logs") };
        let spool = Spool::open(&directory, name).unwrap();
        let config = Config {
            servers: vec![core.address.clone()],
            name: name.into(),
            group: "default".into(),
            capacity: 1,
            stop_after: LONGEST_STOP_AFTER,
        };
        tokio::spawn(Agent::run(config, executor, spool));
        Rig { core, host: fake, facade, directory }
    }

    async fn link(core: &mut Core) -> Link {
        timeout(Duration::from_secs(10), core.links.recv()).await.unwrap().unwrap()
    }

    /// The next message of the agent that `pick` accepts, skipping all others.
    async fn expect<T>(link: &mut Link, what: &str, pick: impl Fn(from_agent::Message) -> Option<T>) -> T {
        let wait = async {
            loop {
                let message = link.from.message().await.unwrap().unwrap();
                if let Some(found) = message.message.and_then(&pick) {
                    return found;
                }
            }
        };
        timeout(Duration::from_secs(10), wait).await.unwrap_or_else(|_| panic!("the agent did not say {what}"))
    }

    async fn hello(link: &mut Link) -> Hello {
        expect(
            link,
            "hello",
            |message| if let from_agent::Message::Hello(hello) = message { Some(hello) } else { None },
        )
        .await
    }

    fn say(link: &Link, message: to_agent::Message) {
        link.to.try_send(Ok(ToAgent { message: Some(message) })).unwrap();
    }

    fn start_message(attempt: i64, heard: u64) -> to_agent::Message {
        let run = Run { dag_id: "d".into(), run_key: "r".into(), conf_json: "{}".into(), ..Run::default() };
        to_agent::Message::Start(Start {
            key: Some(TaskKey { run: 1, task: 0, map: -1 }),
            attempt,
            heard,
            task_id: "t".into(),
            try_number: 1,
            run: Some(run),
            ..Start::default()
        })
    }

    /// An agent that pretends to run tasks, with no connection yet.
    fn stub(name: &str) -> (Agent, PathBuf) {
        let directory = std::env::temp_dir().join(format!("ostro-agent-{name}-{}", std::process::id()));
        drop(std::fs::remove_dir_all(&directory));
        let spool = Spool::open(&directory, name).unwrap();
        let config = Config {
            servers: vec!["http://127.0.0.1:1".into()],
            name: name.into(),
            group: "default".into(),
            capacity: 1,
            stop_after: LONGEST_STOP_AFTER,
        };
        let executor = Executor::Stub { lasts: Duration::from_secs(3600), log: None };
        (Agent::new(config, executor, spool).0, directory)
    }

    #[tokio::test]
    async fn a_new_connection_is_not_dropped_for_the_silence_before_it() {
        let (mut agent, directory) = stub("silence");
        agent.proven = Instant::now() - 4 * HEARTBEAT; // no core for a while
        let (outbound, _messages) = mpsc::channel(100);
        agent.connected(outbound);
        assert!(agent.beat(), "dropped a connection it has just made");
        agent.connected_at = Instant::now() - 4 * HEARTBEAT;
        assert!(!agent.beat(), "stays with a core that never answers");
        std::fs::remove_dir_all(directory).unwrap();
    }

    fn finished(messages: &mut mpsc::Receiver<FromAgent>) -> usize {
        let mut count = 0;
        while let Ok(message) = messages.try_recv() {
            count += usize::from(matches!(message.message, Some(from_agent::Message::Finished(_))));
        }
        count
    }

    #[tokio::test]
    async fn a_held_result_is_not_sent_again_at_every_heartbeat() {
        let (mut agent, directory) = stub("throttle");
        let (outbound, mut messages) = mpsc::channel(100);
        agent.connected(outbound);
        agent.hand_in(lost(&Started { key: Some(TaskKey { run: 1, task: 0, map: -1 }), attempt: 1 }));
        assert!(agent.beat() && agent.beat());
        assert_eq!(finished(&mut messages), 1, "sent again although nothing was lost");
        agent.offered.insert(1, Instant::now().checked_sub(RESEND_AFTER + HEARTBEAT).unwrap());
        assert!(agent.beat());
        assert_eq!(finished(&mut messages), 1, "never sent again");
        agent.connected(agent.outbound.clone().unwrap());
        assert_eq!(finished(&mut messages), 1, "a new connection gets every held result");
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn tries_to_connect_come_less_often_after_failures() {
        let waits: Vec<_> = (0..8).map(|failures| backoff(failures).as_millis()).collect();
        assert_eq!(waits, [200, 400, 800, 1000, 1000, 1000, 1000, 1000]);
        assert_eq!(backoff(u32::MAX), RECONNECT_MAX);
    }

    #[tokio::test]
    async fn heartbeats_that_no_core_confirms_are_forgotten() {
        let (mut agent, directory) = stub("forget");
        let long_ago = Instant::now().checked_sub(agent.config.stop_after + HEARTBEAT).unwrap();
        agent.sent.push_back((0, long_ago));
        agent.stamp();
        assert_eq!(agent.sent.len(), 1, "kept a heartbeat older than the deadline");
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test]
    async fn the_core_hears_that_a_task_began_after_it_failed_over() {
        let mut rig = rig("began").await;
        let mut first = link(&mut rig.core).await;
        let seq = hello(&mut first).await.seq;
        say(&first, to_agent::Message::Heard(Heard { seq }));
        say(&first, start_message(1, seq));
        let order = rig.host.order().await;
        drop(first); // a new core takes over
        let mut second = link(&mut rig.core).await;
        assert_eq!(hello(&mut second).await.known, [1]);

        let (token, id) = (order["task"]["token"].as_str().unwrap(), order["task"]["ti"]["id"].as_str().unwrap());
        let reply = call(&rig.facade, token, "PUT", &format!("task-instances/{id}/rtif"), &[], "{}").await;
        assert_eq!(reply.status, axum::http::StatusCode::CREATED);
        let started = expect(&mut second, "started", |message| match message {
            from_agent::Message::Started(started) => Some(started.attempt),
            _ => None,
        });
        assert_eq!(started.await, 1);
    }

    #[test]
    fn a_result_that_cannot_be_sent_becomes_a_failure() {
        let with = |bytes| {
            let xcoms = vec![ostro_proto::XCom { key: "k".into(), value: "x".repeat(bytes) }];
            sendable(Finished { key: None, attempt: 7, outcome: Some(Outcome::Skipped(ostro_proto::Empty {})), xcoms })
        };
        assert!(matches!(with(1000).outcome, Some(Outcome::Skipped(_))));
        let replaced = with(MAX_MESSAGE_BYTES);
        assert!(matches!(replaced.outcome, Some(Outcome::Failed(Failed { retry: true, .. }))));
        assert!(replaced.xcoms.is_empty() && replaced.attempt == 7);
    }
}
