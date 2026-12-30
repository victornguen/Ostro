//! One term as leader: decide, group-commit the facts every 10 ms, and only then release what follows from them.
//!
//! Order: outputs queue behind each other in batches, batches are written one at a time, and a batch's effects and
//! replies leave only after it and every batch before it committed. An output without facts waits like any other,
//! because it may answer from facts that are not durable yet.
//!
//! The term ends at the first doubt: a fenced batch, a clashing run key, a commit whose outcome is unknown, a lease
//! that ran out on this node's clock, or a fact the core could not fold. What was not committed is dropped, and the
//! node rebuilds its state from the journal before it may lead again.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io::Read as _;
use std::pin::Pin;
use std::time::Duration;

use anyhow::{Context, bail};
use ostro_core::fact::{self, Fact};
use ostro_core::leader::{Input, Leader, MAX_FACTS, Output, PARAMS_ROOM, Refusal, Reply as CoreReply};
use ostro_core::model::{Ms, RunId};
use ostro_proto::v2::ToAgent;
use ostro_store::{Held, MOST_BYTES, MOST_ROWS, NewFact, NewKey, Store, StoreError};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, sleep_until, timeout_at};
use tonic::Status;
use tracing::{info, warn};

use crate::clock::Clock;
use crate::hub::{Answer, Command, Hub, Read, Reply};
use crate::node::stopped;
use crate::standby::{self, Built, Follower, Recent};
use crate::wire;

pub const LEASE: Duration = Duration::from_secs(5);
/// An idle leader renews its lease with an empty batch this often.
const IDLE: Duration = Duration::from_secs(1);
const BATCH: Duration = Duration::from_millis(10);
/// After a batch failed before `COMMIT`: nothing was written, so the same batch is tried again.
const RETRY: Duration = Duration::from_millis(50);
const UPKEEP: Duration = Duration::from_secs(3600);
// One output is one batch. Besides its facts it writes a key row per run it creates, and the core starts another
// run only while room for a whole one is left: a few hundred at most, within the difference.
const _: () = assert!(MAX_FACTS + 500 <= MOST_ROWS, "an output must fit one batch");
// In bytes: the large fact of its input (an IR at most, or a run's params with its flow's defaults, which are part
// of an IR), the runs a schedule creates up to `PARAMS_ROOM` and the one that passes it (its defaults, again part
// of an IR), and every other fact under 1 KiB.
const _: () = assert!(
    2 * wire::MOST_IR_BYTES + wire::MOST_PARAMS_BYTES + PARAMS_ROOM + MAX_FACTS * 1024 <= MOST_BYTES,
    "an output must fit one batch"
);
/// Commands the gateway may queue for the leader before it has to wait.
const INBOX: usize = 10_000;

/// A lease just taken.
pub struct Term {
    /// The leader's own connection: nothing else waits for it, and the next leader ends its sessions by name.
    pub own: Store,
    pub held: Held,
    /// Sent just before the takeover: the lease lasts from at least then.
    pub asked_at: Instant,
}

struct Encoded {
    at: Ms,
    kind: &'static str,
    payload: Vec<u8>,
}

struct Key {
    flow: String,
    key: String,
    run: RunId,
}

#[derive(Default)]
struct Rows {
    facts: Vec<Encoded>,
    keys: Vec<Key>,
}

/// What leaves once an output's facts are committed.
struct Release {
    /// Each with the agent and the stream it was decided for.
    messages: Vec<(String, u64, ToAgent)>,
    reply: Option<(Reply, Result<Answer, Status>)>,
}

/// Outputs that are committed together.
struct Batch {
    rows: Rows,
    bytes: usize,
    releases: Vec<Release>,
    due: Instant,
    /// Failed once already: logged then.
    failed: bool,
}

impl Batch {
    fn new() -> Self {
        Self { rows: Rows::default(), bytes: 0, releases: Vec::new(), due: Instant::now() + BATCH, failed: false }
    }

    fn count(&self) -> usize {
        self.rows.facts.len() + self.rows.keys.len()
    }
}

type Write = Pin<Box<dyn Future<Output = (Instant, Rows, Result<i64, StoreError>)> + Send>>;

struct Writing {
    write: Write,
    releases: Vec<Release>,
    failed: bool,
}

struct Leading<'a> {
    own: Store,
    hub: &'a Hub,
    epoch: i64,
    clock: Clock,
    leader: Leader,
    /// By agent, the stream whose `Up` the core has been given and that is not cut. The hub may have a newer one, whose
    /// `Up` still waits in the inbox: what is decided until then is not for that one.
    streams: HashMap<String, u64>,
    recent: Recent,
    built: Built,
    /// The journal ends here, as far as this term has committed.
    last_seq: i64,
    /// The seq the last fact decided so far will have: the state is the fold of the journal up to here.
    decided: i64,
    /// Waiting to be written, oldest first. Only the last one takes more outputs.
    open: VecDeque<Batch>,
    writing: Option<Writing>,
    retry_at: Option<Instant>,
    /// When the last successful batch was sent.
    sent: Instant,
    /// Until when the lease holds for certain, by this node's clock: a full lease from the last renewal that
    /// succeeded, counted from when it was sent.
    valid_until: Instant,
}

/// Leads until the term ends. `Ok` after a planned hand-off; an error says why the node stepped down.
pub async fn lead(
    term: Term,
    plain: &Store,
    follower: Follower,
    hub: &Hub,
    reads: &mut mpsc::Receiver<Read>,
    stop: &mut watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let Term { own, held, asked_at } = term;
    let valid_until = asked_at + LEASE;
    let clock = Clock::new(held.now, Instant::now());
    // The node looked before it asked for the lease. Nothing is changed here: a change may take longer than the lease.
    timeout_at(valid_until, plain.check_schema()).await.context("reading what the schema has took too long")??;
    // Before the first batch, which needs a partition for today.
    timeout_at(valid_until, plain.keep_fact_partitions()).await.context("making partitions took too long")??;
    let mut upkeep = JoinSet::new(); // stops its task when the term ends
    upkeep.spawn(keep_partitions(plain.clone()));

    let leader = Leader::take_over(follower.state, held.epoch, seed().context("no seed for tokens")?, clock.now());
    let runs = leader.state().runs().len();
    info!(epoch = held.epoch, last_seq = held.last_seq, runs, took = ?asked_at.elapsed(), "leading");
    let (inbox, mut commands) = mpsc::channel::<Command>(INBOX);
    hub.set_leader(Some((held.epoch, inbox)));
    let mut term = Leading {
        own,
        hub,
        epoch: held.epoch,
        clock,
        leader,
        streams: HashMap::new(),
        recent: follower.recent,
        built: Built::default(), // the last one was made without what a leader knows
        last_seq: held.last_seq,
        decided: held.last_seq,
        open: VecDeque::new(),
        writing: None,
        retry_at: None,
        sent: asked_at,
        valid_until,
    };
    loop {
        let now = Instant::now();
        let write_at = term.write_at(now);
        let wakeup = term.leader.next_wakeup().map(|at| term.clock.instant(at));
        // Full batches stop the intake, so the gateway has to wait.
        let room = term.open.len() < 2;
        tokio::select! {
            biased;
            () = sleep_until(term.valid_until) => bail!("the lease ran out on this node's clock"),
            () = stopped(stop) => break,
            done = written(&mut term.writing) => term.written(done)?,
            () = sleep_until(write_at.unwrap_or(now)), if write_at.is_some() => term.write(),
            () = sleep_until(wakeup.unwrap_or(now)), if wakeup.is_some() && room => term.decide(Input::Tick, None)?,
            read = reads.recv(), if room => term.read(read.context("the gateway is gone")?)?,
            command = commands.recv(), if room => {
                let Command { input, reply, session } = command.context("the gateway is gone")?;
                term.follow(&input, session);
                term.decide(input, reply)?;
            }
        }
    }
    // Planned hand-off. Commands not yet taken are refused with the inbox; what was decided is committed and released.
    drop(commands);
    while term.writing.is_some() || !term.open.is_empty() {
        if term.writing.is_none() {
            if let Some(at) = term.retry_at {
                sleep_until(at).await;
            }
            term.write();
        }
        let done = timeout_at(term.valid_until, written(&mut term.writing)).await;
        term.written(done.context("the lease ran out during the hand-off")?)?;
    }
    // Nothing writes after this: a batch would renew the lease again.
    timeout_at(term.valid_until, term.own.release(term.epoch)).await.context("releasing the lease took too long")??;
    info!(epoch = term.epoch, last_seq = term.last_seq, "handed the lease off");
    Ok(())
}

impl Leading<'_> {
    /// Keeps `streams`, before the core decides on the input.
    fn follow(&mut self, input: &Input, session: Option<u64>) {
        match (input, session) {
            (Input::AgentUp { agent, .. }, Some(session)) => drop(self.streams.insert(agent.clone(), session)),
            (Input::AgentCut { agent }, _) => drop(self.streams.remove(agent)),
            _ => {}
        }
    }

    fn decide(&mut self, input: Input, reply: Option<Reply>) -> anyhow::Result<()> {
        let output = self.leader.decide(input, self.clock.now());
        if let Some(fault) = output.fault {
            bail!("the core made a fact it cannot fold: {fault}");
        }
        // Such a leader creates no run. The next epoch starts counting again.
        self.leader.ids_left()?;
        let answer = reply.map(|reply| (reply, answer(&output)));
        let Output { facts, effects, ended, .. } = output;
        for fact in &facts {
            self.recent.note(fact);
        }
        for (run, row) in ended {
            self.recent.keep(run, &row);
        }
        // One for an agent without a stream goes nowhere: it is told again after its next `Up`.
        let messages = effects.into_iter().filter_map(|effect| {
            let (agent, message) = wire::to_agent(self.epoch, effect);
            let session = *self.streams.get(&agent)?;
            Some((agent, session, message))
        });
        let messages = messages.collect();
        self.queue(facts, Release { messages, reply: answer })
    }

    /// Answers from the state as it will be once everything decided so far is committed.
    fn read(&mut self, read: Read) -> anyhow::Result<()> {
        let state = (self.leader.state(), self.decided);
        let (reply, answer) = standby::answer(read, state, &self.recent, Some(&self.leader), &mut self.built);
        self.queue(Vec::new(), Release { messages: Vec::new(), reply: Some((reply, answer)) })
    }

    fn queue(&mut self, facts: Vec<Fact>, release: Release) -> anyhow::Result<()> {
        if facts.is_empty() && self.open.is_empty() && self.writing.is_none() {
            // Everything it may depend on is committed.
            return self.release(vec![release]);
        }
        let mut rows = Rows::default();
        for fact in &facts {
            if let Fact::RunCreated { run, flow, key, .. } = fact {
                rows.keys.push(Key { flow: flow.clone(), key: key.clone(), run: *run });
            }
            let (kind, payload) = fact::encode(fact).context("a fact cannot be encoded")?;
            rows.facts.push(Encoded { at: fact.at(), kind, payload });
        }
        let (count, bytes) =
            (rows.facts.len() + rows.keys.len(), rows.facts.iter().map(|f| f.payload.len()).sum::<usize>());
        // Its facts must be committed together, and the journal takes no larger batch.
        if count > MOST_ROWS || bytes > MOST_BYTES {
            bail!("an output of {count} rows and {bytes} bytes does not fit in a batch");
        }
        self.decided += i64::try_from(rows.facts.len())?;
        let fits = |batch: &Batch| batch.count() + count <= MOST_ROWS && batch.bytes + bytes <= MOST_BYTES;
        if !self.open.back().is_some_and(fits) {
            self.open.push_back(Batch::new());
        }
        if let Some(batch) = self.open.back_mut() {
            batch.rows.facts.append(&mut rows.facts);
            batch.rows.keys.append(&mut rows.keys);
            batch.bytes += bytes;
            batch.releases.push(release);
        }
        Ok(())
    }

    fn write_at(&self, now: Instant) -> Option<Instant> {
        if self.writing.is_some() {
            return None;
        }
        let Some(front) = self.open.front() else { return Some(self.sent + IDLE) };
        // A batch that another one follows is full.
        let due = if self.open.len() > 1 { now } else { front.due };
        Some(self.retry_at.map_or(due, |retry| retry.max(due)))
    }

    /// Writes the oldest batch, or an empty one that only renews the lease.
    fn write(&mut self) {
        let batch = self.open.pop_front().unwrap_or_else(Batch::new);
        let (own, epoch, prev_seq, rows) = (self.own.clone(), self.epoch, self.last_seq, batch.rows);
        let write = Box::pin(async move {
            let sent = Instant::now();
            let facts: Vec<NewFact<'_>> =
                rows.facts.iter().map(|f| NewFact { at: f.at, kind: f.kind, payload: &f.payload }).collect();
            let keys: Vec<NewKey<'_>> =
                rows.keys.iter().map(|k| NewKey { flow: &k.flow, key: &k.key, run: k.run, generation: 1 }).collect();
            let result = own.append(epoch, prev_seq, &facts, &keys, LEASE).await;
            drop((facts, keys));
            (sent, rows, result)
        });
        self.writing = Some(Writing { write, releases: batch.releases, failed: batch.failed });
    }

    fn written(&mut self, (sent, rows, result): (Instant, Rows, Result<i64, StoreError>)) -> anyhow::Result<()> {
        let Some(Writing { releases, failed, .. }) = self.writing.take() else { return Ok(()) };
        match result {
            Ok(last_seq) => {
                self.last_seq = last_seq;
                self.sent = sent;
                self.valid_until = sent + LEASE;
                self.retry_at = None;
                self.release(releases)
            }
            // Nothing was written: the transaction cannot commit without `COMMIT`. Same epoch, same `prev_seq`.
            Err(StoreError::Database(error)) => {
                if !failed {
                    // Ids only: values and params may hold secrets.
                    warn!(epoch = self.epoch, facts = %describe(&rows), "the journal refused a batch: {error}");
                }
                let bytes = rows.facts.iter().map(|f| f.payload.len()).sum();
                let batch = Batch { rows, bytes, releases, due: Instant::now(), failed: true };
                self.open.push_front(batch);
                self.retry_at = Some(Instant::now() + RETRY);
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Invariant 2: the only place where effects and replies leave, and only after their facts are committed.
    fn release(&self, releases: Vec<Release>) -> anyhow::Result<()> {
        // A commit proves the lease only for the moment it ran.
        if Instant::now() >= self.valid_until {
            bail!("the lease ran out before the effects could be released");
        }
        for Release { messages, reply } in releases {
            for (agent, session, message) in messages {
                self.hub.send(&agent, session, message);
            }
            if let Some((reply, answer)) = reply {
                drop(reply.send(answer)); // the caller may have given up
            }
        }
        Ok(())
    }
}

fn answer(output: &Output) -> Result<Answer, Status> {
    match &output.reply {
        CoreReply::Done => Ok(Answer::Done),
        &CoreReply::Run(run) => {
            let created =
                output.facts.iter().any(|fact| matches!(fact, Fact::RunCreated { run: new, .. } if *new == run));
            Ok(Answer::Run { run, existed: !created })
        }
        CoreReply::Refused(Refusal::Flow) => Err(Status::not_found("no such active flow")),
        CoreReply::Refused(Refusal::UnknownFlow) => Err(Status::not_found("no flow of this name was ever published")),
        CoreReply::Refused(Refusal::UnknownRun) => Err(Status::not_found("no unfinished run with this id")),
        CoreReply::Refused(Refusal::IdsExhausted) => Err(Status::unavailable("the leader is out of run ids")),
        CoreReply::Refused(Refusal::ReservedKey) => {
            Err(Status::invalid_argument("key: this form is reserved for scheduled runs"))
        }
        CoreReply::Refused(Refusal::Feature) => Err(Status::invalid_argument("the leader does not know this feature")),
        &CoreReply::Refused(Refusal::FeatureOff(feature)) => {
            let name = feature.name();
            Err(Status::failed_precondition(format!("the feature {name} is not enabled on this cluster")))
        }
        CoreReply::Refused(Refusal::MissingParams(names)) => {
            // The message travels in a header: a flow may declare thousands of parameters.
            let (named, more) = names.split_at(names.len().min(10));
            let more = if more.is_empty() { String::new() } else { format!(" and {} more", more.len()) };
            let named = named.join(", ");
            Err(Status::invalid_argument(format!(
                "params: no value for {named}{more}, which the flow declares without a default"
            )))
        }
    }
}

/// Waits for the write in progress, or for ever if there is none.
async fn written(writing: &mut Option<Writing>) -> (Instant, Rows, Result<i64, StoreError>) {
    match writing {
        Some(writing) => (&mut writing.write).await,
        None => std::future::pending().await,
    }
}

/// What a batch holds, without values.
fn describe(rows: &Rows) -> String {
    let facts = rows.facts.iter().map(|fact| fact.kind.to_owned());
    let keys = rows.keys.iter().map(|key| format!("run {} {}/{}", key.run, key.flow, key.key));
    facts.chain(keys).collect::<Vec<_>>().join(", ")
}

/// Tokens carry a nonce from this, so a token is never issued twice, even after lost writes.
fn seed() -> std::io::Result<u64> {
    let mut bytes = [0; 8];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(u64::from_le_bytes(bytes))
}

async fn keep_partitions(store: Store) {
    loop {
        sleep(UPKEEP).await;
        for result in [store.keep_fact_partitions().await, store.drop_old_fact_partitions().await] {
            if let Err(error) = result {
                warn!("journal partitions: {error}");
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests {
    use ostro_core::leader::Build;
    use serde_json::json;
    use tokio::sync::oneshot;

    use super::*;
    use crate::views::tests::{flow, task};

    /// A message is for the stream whose `Up` the core has been given, not for the newest one the hub has: while the
    /// `Up` of that one waits in the inbox, the core still decides for the one before.
    ///
    /// The inbox is filled without an await, and all of this is one task: the leader sees none of it before it is whole.
    #[tokio::test]
    async fn what_is_decided_while_a_newer_streams_up_waits_does_not_go_to_that_stream() {
        let store = Store::memory();
        let asked_at = Instant::now();
        let held = store.take_over("node", "http://node.test", LEASE).await.unwrap().unwrap();
        let follower = Follower::load(&store).await.unwrap();
        let (reads, mut asked) = mpsc::channel(1);
        let (hub, (_stop, mut stopping)) = (Hub::new(reads), watch::channel(false));
        let term = Term { own: store.clone(), held, asked_at };
        let led = lead(term, &store, follower, &hub, &mut asked, &mut stopping);

        let test = async {
            while hub.leader().is_none() {
                tokio::task::yield_now().await;
            }
            let (_, inbox) = hub.leader().unwrap();
            let open = |features: &[&str]| {
                let (stream, heard) = mpsc::channel(10);
                let opened = hub.open("w", stream).unwrap();
                let features = features.iter().map(|&feature| feature.to_owned()).collect();
                let build = Build { protocol: 2, features };
                let up = Input::AgentUp { agent: "w".into(), pool: "p".into(), capacity: 1, build, attempts: vec![] };
                (opened, up, heard)
            };
            let ask = |input| {
                let (reply, answer) = oneshot::channel();
                assert!(inbox.try_send(Command { input, reply: Some(reply), session: None }).is_ok());
                answer
            };

            let (old, up, _heard) = open(&["code"]);
            assert!(hub.forward("w", old.session, inbox.try_reserve().unwrap(), up));
            let image = format!("code:sha256:{}", "0".repeat(64));
            let _put = ask(Input::PutFlow(flow("f", &[task("a", json!({}))], json!({"image": image}))));
            let (flow, key) = ("f".to_owned(), "k".to_owned());
            let run = ask(Input::Trigger { flow, key, params: json!({}), existing: None, partition: None });
            let (new, up, mut heard) = open(&[]);
            assert!(hub.forward("w", new.session, inbox.try_reserve().unwrap(), up));
            let last = ask(Input::SetLimit { name: "x".into(), capacity: 1 });

            run.await.unwrap().unwrap();
            // Answers and messages leave in the order they were decided in.
            last.await.unwrap().unwrap();
            let heard = heard.try_recv();
            assert!(matches!(heard, Err(mpsc::error::TryRecvError::Empty)), "decided for the stream before: {heard:?}");
            // Not because nothing was assigned.
            let facts = store.read_page(0, 100).await.unwrap().facts;
            assert_eq!(facts.iter().filter(|fact| fact.kind == "task_assigned").count(), 1);
        };
        tokio::select! {
            ended = led => panic!("the term ended: {ended:?}"),
            done = tokio::time::timeout(Duration::from_secs(10), test) => done.unwrap(),
        }
    }
}
