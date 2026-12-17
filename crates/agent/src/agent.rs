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
    outbound: Option<mpsc::Sender<FromAgent>>,
    reports: mpsc::Sender<(i64, Report)>,
}

impl Agent {
    pub async fn run(config: Config, executor: Executor, spool: Spool) -> anyhow::Result<()> {
        let (reports, mut finished) = mpsc::channel(1024);
        let mut agent = Self {
            config,
            executor: Arc::new(executor),
            spool,
            running: HashMap::new(),
            seen: BTreeSet::new(),
            seq: 0,
            sent: VecDeque::new(),
            proven: Instant::now(),
            outbound: None,
            reports,
        };
        let mut beat = interval(HEARTBEAT);
        beat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut next_server = 0;
        let mut connecting = agent.connect(next_server);
        let mut inbound: Option<Streaming<ToAgent>> = None;
        loop {
            tokio::select! {
                connection = &mut connecting, if inbound.is_none() => match connection.context("connection task")? {
                    Ok((outbound, stream)) => {
                        agent.outbound = Some(outbound);
                        inbound = Some(stream);
                        agent.repeat_results();
                        agent.report_predecessors();
                    }
                    Err(reason) => {
                        warn!("{reason:#}");
                        next_server += 1;
                        connecting = agent.connect(next_server);
                    }
                },
                message = next(&mut inbound) => match message {
                    Some(message) => agent.receive(message),
                    None => {
                        info!("the core is gone, looking for the next one");
                        (inbound, agent.outbound) = (None, None);
                        connecting = agent.connect(next_server);
                    }
                },
                Some((attempt, report)) = finished.recv() => agent.finish(attempt, report),
                _ = beat.tick() => {
                    agent.enforce_deadline();
                    if inbound.is_some() && agent.proven.elapsed() > 3 * HEARTBEAT {
                        warn!("the core does not answer, looking for another one");
                        (inbound, agent.outbound) = (None, None);
                        next_server += 1;
                        connecting = agent.connect(next_server);
                    } else if inbound.is_some() {
                        let seq = agent.stamp();
                        agent.say(from_agent::Message::Heartbeat(Heartbeat { seq }));
                        agent.repeat_results();
                    }
                }
            }
        }
    }

    /// Tries one server. Which attempts are known here is only right at this moment, so each try gets a new `Hello`.
    fn connect(&mut self, number: usize) -> JoinHandle<anyhow::Result<Connection>> {
        let server = self.config.servers[number % self.config.servers.len()].clone();
        let hello = from_agent::Message::Hello(self.hello());
        tokio::spawn(async move {
            sleep(Duration::from_millis(200)).await;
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
        self.seq
    }

    /// Never waits. What is lost with a full or broken connection is repeated later.
    fn say(&self, message: from_agent::Message) {
        if let Some(outbound) = &self.outbound {
            drop(outbound.try_send(FromAgent { message: Some(message) }));
        }
    }

    fn repeat_results(&self) {
        for result in self.spool.held() {
            self.say(from_agent::Message::Finished(result.clone()));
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
            Some(to_agent::Message::Accepted(answer)) => self.spool.forget(answer.attempt),
            Some(to_agent::Message::Rejected(answer)) => {
                warn!(attempt = answer.attempt, "the core did not need this result");
                self.spool.forget(answer.attempt);
            }
            Some(to_agent::Message::Heard(heard)) => self.heard(heard.seq),
            Some(to_agent::Message::Reconnect(_)) => {
                let hello = self.hello();
                self.say(from_agent::Message::Hello(hello));
                self.repeat_results();
            }
            None => {}
        }
    }

    fn heard(&mut self, seq: u64) {
        if let Some(&(_, at)) = self.sent.iter().find(|(sent, _)| *sent == seq) {
            self.proven = self.proven.max(at);
        }
        // Older ones are past the deadline: a start based on them is refused, and so is one based on nothing.
        while self.sent.front().is_some_and(|(_, at)| at.elapsed() > self.config.stop_after) {
            self.sent.pop_front();
        }
    }

    fn start(&mut self, start: Start) {
        let started = Started { key: start.key, attempt: start.attempt };
        if !self.seen.insert(start.attempt) {
            if self.running.contains_key(&start.attempt) {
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
        self.running.insert(start.attempt, Running { started, stop: Some(stop) });
        let (executor, reports) = (self.executor.clone(), self.reports.clone());
        let begun = self.outbound.clone();
        tokio::spawn(async move {
            let attempt = start.attempt;
            let begin = move || {
                if let Some(outbound) = begun {
                    drop(outbound.try_send(FromAgent { message: Some(from_agent::Message::Started(started)) }));
                }
            };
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
        self.say(from_agent::Message::Finished(result));
    }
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
