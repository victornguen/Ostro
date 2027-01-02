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
use ostro_core::fact::{self, Fact, Trigger};
use ostro_core::leader::{Input, Leader, MAX_FACTS, Output, PARAMS_ROOM, Refusal, Reply as CoreReply};
use ostro_core::model::{Ms, RunId};
use ostro_proto::v2::ToAgent;
use ostro_store::{Actor, Held, MOST_BYTES, MOST_ROWS, NewAudit, NewFact, NewKey, Store, StoreError};
use serde_json::json;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, sleep_until, timeout_at};
use tonic::Status;
use tracing::{info, warn};

use crate::clock::Clock;
use crate::hub::{Answer, Command, Hub, Read, Reply};
use crate::identity::MOST_AUDIT_BYTES;
use crate::keep::Keep;
use crate::node::stopped;
use crate::standby::{self, Built, Follower, Recent};
use crate::wire;

pub const LEASE: Duration = Duration::from_secs(5);
/// An idle leader renews its lease with an empty batch this often.
const IDLE: Duration = Duration::from_secs(1);
const BATCH: Duration = Duration::from_millis(10);
/// After a batch failed before `COMMIT`: nothing was written, so the same batch is tried again.
const RETRY: Duration = Duration::from_millis(50);
pub const UPKEEP: Duration = Duration::from_secs(3600);
/// After the days ahead could not be made, as somebody was reading, or while there is more to remove.
const UPKEEP_AGAIN: Duration = Duration::from_secs(60);
// One output is one batch. Besides its facts it writes an audit row, and a key row per run it creates, and the core
// starts another run only while room for a whole one is left: a few hundred at most, within the difference.
const _: () = assert!(MAX_FACTS + 500 <= MOST_ROWS, "an output must fit one batch");
// In bytes: the large fact of its input (an IR at most, or a run's params with its flow's defaults, which are part
// of an IR), the runs a schedule creates up to `PARAMS_ROOM` and the one that passes it (its defaults, again part
// of an IR), every other fact under 1 KiB, and its audit row.
const _: () = assert!(
    2 * wire::MOST_IR_BYTES + wire::MOST_PARAMS_BYTES + PARAMS_ROOM + MAX_FACTS * 1024 + MOST_AUDIT_BYTES <= MOST_BYTES,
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
    audit: Vec<NewAudit>,
}

impl Rows {
    fn count(&self) -> usize {
        self.facts.len() + self.keys.len() + self.audit.len()
    }

    /// As the journal counts them.
    fn bytes(&self) -> usize {
        self.facts.iter().map(|fact| fact.payload.len()).chain(self.audit.iter().map(NewAudit::bytes)).sum()
    }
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
    (plain, keep): (&Store, &Keep),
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
    // Before the first batch, which needs a partition for today. The days ahead can wait for who reads the tables now.
    timeout_at(valid_until, plain.keep_today()).await.context("making partitions took too long")??;
    let mut tasks = JoinSet::new(); // stops its task when the term ends
    tasks.spawn(upkeep(plain.clone(), keep.clone(), held.epoch));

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
            () = sleep_until(wakeup.unwrap_or(now)), if wakeup.is_some() && room => term.decide(Input::Tick, None, None)?,
            read = reads.recv(), if room => term.read(read.context("the gateway is gone")?)?,
            command = commands.recv(), if room => {
                let Command { input, reply, session, by } = command.context("the gateway is gone")?;
                term.follow(&input, session);
                term.decide(input, reply, by)?;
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

    fn decide(&mut self, input: Input, reply: Option<Reply>, by: Option<Actor>) -> anyhow::Result<()> {
        let gone = match &input {
            Input::AgentGone { agent } if by.is_some() => Some(agent.clone()),
            _ => None,
        };
        let output = self.leader.decide(input, self.clock.now());
        if let Some(fault) = output.fault {
            bail!("the core made a fact it cannot fold: {fault}");
        }
        // Such a leader creates no run. The next epoch starts counting again.
        self.leader.ids_left()?;
        let answer = reply.map(|reply| (reply, answer(&output)));
        let Output { facts, effects, ended, .. } = output;
        // The time of its facts, which is one, or else what the core would give one now.
        let at = facts.last().map_or_else(|| self.clock.now().max(self.leader.state().time()), Fact::at);
        let audit = by.and_then(|by| {
            // Recorded also if it says nothing new or the agent had nothing: which agents there are is no fact, and a
            // person has said that a worker is dead.
            let gone = gone.map(|agent| ("AgentGone", agent, json!({})));
            let (action, target, details) = gone.or_else(|| facts.iter().find_map(done))?;
            Some(NewAudit { at, by, action, target, details })
        });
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
        self.queue(facts, audit, Release { messages, reply: answer })
    }

    /// Answers from the state as it will be once everything decided so far is committed.
    fn read(&mut self, read: Read) -> anyhow::Result<()> {
        let state = (self.leader.state(), self.decided);
        let (reply, answer) = standby::answer(read, state, &self.recent, Some(&self.leader), &mut self.built);
        self.queue(Vec::new(), None, Release { messages: Vec::new(), reply: Some((reply, answer)) })
    }

    fn queue(&mut self, facts: Vec<Fact>, audit: Option<NewAudit>, release: Release) -> anyhow::Result<()> {
        if facts.is_empty() && audit.is_none() && self.open.is_empty() && self.writing.is_none() {
            // Everything it may depend on is committed.
            return self.release(vec![release]);
        }
        let mut rows = Rows { audit: audit.into_iter().collect(), ..Rows::default() };
        for fact in &facts {
            if let Fact::RunCreated { run, flow, key, .. } = fact {
                rows.keys.push(Key { flow: flow.clone(), key: key.clone(), run: *run });
            }
            let (kind, payload) = fact::encode(fact).context("a fact cannot be encoded")?;
            rows.facts.push(Encoded { at: fact.at(), kind, payload });
        }
        let (count, bytes) = (rows.count(), rows.bytes());
        // Its rows must be committed together, and the journal takes no larger batch.
        if count > MOST_ROWS || bytes > MOST_BYTES {
            bail!("an output of {count} rows and {bytes} bytes does not fit in a batch");
        }
        self.decided += i64::try_from(rows.facts.len())?;
        let fits = |batch: &Batch| batch.rows.count() + count <= MOST_ROWS && batch.bytes + bytes <= MOST_BYTES;
        if !self.open.back().is_some_and(fits) {
            self.open.push_back(Batch::new());
        }
        if let Some(batch) = self.open.back_mut() {
            batch.rows.facts.append(&mut rows.facts);
            batch.rows.keys.append(&mut rows.keys);
            batch.rows.audit.append(&mut rows.audit);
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
            let result = own.append(epoch, prev_seq, &facts, &keys, &rows.audit, LEASE).await;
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
                let bytes = rows.bytes();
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

/// What a fact says a caller did: the name of the call, what it was done to, and the details. `None` for a fact that
/// the system makes by itself. Each of the others comes of its own call alone, once at most, and only if that changed
/// something; an output also has facts of whatever was due by then.
fn done(fact: &Fact) -> Option<(&'static str, String, serde_json::Value)> {
    Some(match fact {
        Fact::FlowActivated { flow, version, .. } => ("PutFlow", flow.clone(), json!({"version": version})),
        Fact::FlowDeactivated { flow, .. } => ("Deactivate", flow.clone(), json!({})),
        Fact::SchedulePaused { flow, paused, .. } => ("SetPaused", flow.clone(), json!({"paused": paused})),
        Fact::LimitSet { name, capacity, .. } => ("SetLimit", name.clone(), json!({"capacity": capacity})),
        // Never the parameters: they may be large, or secret.
        Fact::RunCreated { run, flow, key, trigger: Trigger::Manual, .. } => {
            ("Trigger", format!("run:{run}"), json!({"flow": flow, "key": key, "run": run}))
        }
        Fact::RunCancelling { run, .. } => ("Cancel", format!("run:{run}"), json!({})),
        Fact::FeatureEnabled { feature, .. } => ("EnableFeature", feature.name().into(), json!({})),
        _ => return None,
    })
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
    let audit = rows.audit.iter().map(|row| format!("who did {} of {}", row.action, row.target));
    facts.chain(keys).chain(audit).collect::<Vec<_>>().join(", ")
}

/// Tokens carry a nonce from this, so a token is never issued twice, even after lost writes.
fn seed() -> std::io::Result<u64> {
    let mut bytes = [0; 8];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(u64::from_le_bytes(bytes))
}

/// Makes the days ahead and removes what is older than it is kept, for as long as the term lasts.
async fn upkeep(store: Store, keep: Keep, epoch: i64) {
    loop {
        let made = store.keep_partitions().await;
        if let Err(error) = &made {
            warn!("journal partitions: {error}");
        }
        store.room().await;
        let again = keep.upkeep(&store, epoch).await || made.is_err();
        sleep(if again { UPKEEP_AGAIN } else { UPKEEP }).await;
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests {
    use ostro_core::leader::Build;
    use serde_json::json;
    use sqlx::PgPool;
    use tokio::sync::oneshot;

    use super::*;
    use crate::keep::Ages;
    use crate::node::tests::Scratch;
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
        let keep = Keep::default();
        let led = lead(term, (&store, &keep), follower, &hub, &mut asked, &mut stopping);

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
                assert!(inbox.try_send(Command { input, reply: Some(reply), session: None, by: None }).is_ok());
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

    /// Somebody reads the journal and the record in a transaction that stays open, as a dump does, from before the term
    /// until well into it. Meanwhile the leader makes the days ahead and drops old ones, as it does at the start of each
    /// term, and none of that gets its lock. In YugabyteDB each try keeps the batches behind it for up to two seconds.
    /// The record's day ahead is not tried: that waits for the next pass once the journal's could not be made.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_term_begins_and_goes_on_while_the_days_cannot_be_made_or_dropped() {
        let Some(scratch) = Scratch::new("long_reader").await else { return };
        let plain = scratch.store().await;
        plain.keep_partitions().await.unwrap();
        let db = PgPool::connect(&scratch.url).await.unwrap();
        let days = "do $$ declare part text; begin
                        foreach part in array array['fact', 'audit'] loop
                            execute format('drop table %I', part || '_' || to_char(current_date + 7, 'YYYYMMDD'));
                            execute format('create table %I partition of %I for values from (%L) to (%L)',
                                           part || '_20200101', part, '2020-01-01Z', '2020-01-02Z');
                        end loop;
                    end $$";
        sqlx::raw_sql(days).execute(&db).await.unwrap();
        // So that upkeep tries to drop one of each.
        assert_eq!(plain.old_fact_partitions(30).await.unwrap().gone, 1);
        assert_eq!(plain.old_audit_partitions(1).await.unwrap().gone, 1);
        let mut reader = db.begin().await.unwrap();
        sqlx::raw_sql("select from fact; select from audit").execute(&mut *reader).await.unwrap();
        // Postgres has one try for each lock, of 200 ms, and no pause after it.
        let yugabyte = plain.database().unwrap().yugabyte;
        let reads = Duration::from_secs(if yugabyte { 40 } else { 5 });

        let own = Store::connect_as(&scratch.url, 0, "holder").await.unwrap();
        let (begun, asked_at) = (Instant::now(), Instant::now());
        let held = own.take_over("holder", "http://node.test", LEASE).await.unwrap().unwrap();
        let follower = Follower::load(&plain).await.unwrap();
        let (reads_of, mut asked) = mpsc::channel(1);
        let (hub, (_stop, mut stopping)) = (Hub::new(reads_of), watch::channel(false));
        let keep = Keep::new(Ages { audit: Some(1), ..Ages::default() }, None);
        let led = lead(Term { own, held, asked_at }, (&plain, &keep), follower, &hub, &mut asked, &mut stopping);

        let batches = async {
            while hub.leader().is_none() {
                sleep(Duration::from_millis(1)).await;
            }
            println!("it leads after {:?}", begun.elapsed());
            let (_, inbox) = hub.leader().unwrap();
            let (mut written, mut longest, mut behind) = (vec![Instant::now()], Duration::ZERO, Duration::ZERO);
            while begun.elapsed() < reads {
                let sent = Instant::now();
                let (reply, answer) = oneshot::channel();
                let input = Input::SetLimit { name: "l".into(), capacity: written.len() as u32 };
                let by = Some(Actor { name: "a".into(), ..Actor::default() });
                assert!(inbox.try_send(Command { input, reply: Some(reply), session: None, by }).is_ok());
                answer.await.unwrap().unwrap();
                behind = behind.max(sent.elapsed());
                longest = longest.max(written.last().unwrap().elapsed());
                written.push(Instant::now());
                sleep(Duration::from_secs(1).saturating_sub(sent.elapsed())).await;
            }
            println!(
                "{} batches in {reads:?}: {longest:?} at most from one written batch to the next, {behind:?} at most for one",
                written.len() - 1
            );
            longest
        };
        // Or nothing would have been in the way of the batches, and all of this would say nothing.
        let waited = crate::kit::until_upkeep_waits(&db);
        let longest = tokio::select! {
            ended = led => panic!("the term ended: {ended:?}"),
            (longest, ()) = async { tokio::join!(batches, waited) } => longest,
        };
        // The reader was in the way of each.
        let there = "select to_regclass('fact_20200101') is not null and to_regclass('audit_20200101') is not null
                        and to_regclass('fact_' || to_char(current_date + 7, 'YYYYMMDD')) is null";
        assert!(sqlx::query_scalar::<_, bool>(there).fetch_one(&db).await.unwrap());
        assert!(longest < LEASE - Duration::from_secs(1), "{longest:?}");
        reader.rollback().await.unwrap();
        scratch.drop().await;
    }

    /// An output also has facts of what was due by then, so that there are facts says nothing of the call.
    #[test]
    fn a_call_that_changed_nothing_has_no_row_when_a_schedule_was_due() {
        let schedule = json!({"schedule": {"kind": "every", "ms": 1000, "anchor": 0, "interval": false}});
        let limit = |capacity| Input::SetLimit { name: "l".into(), capacity };
        let mut leader = Leader::take_over(ostro_core::state::State::default(), 1, 7, 0);
        leader.decide(limit(1), 0);
        leader.decide(Input::PutFlow(flow("f", &[task("a", json!({}))], schedule)), 0);
        for (capacity, at, wanted) in
            [(1, 1000, None), (2, 2000, Some(("SetLimit", "l".to_owned(), json!({"capacity": 2}))))]
        {
            let facts = leader.decide(limit(capacity), at).facts;
            assert!(facts.iter().any(|fact| matches!(fact, Fact::RunCreated { .. })), "{facts:?}");
            assert_eq!(facts.iter().filter_map(done).collect::<Vec<_>>(), Vec::from_iter(wanted));
        }
    }
    /// The journal refuses a batch over its limits for good, and a leader that had counted less would step down.
    #[tokio::test]
    async fn a_batch_with_audit_rows_is_counted_as_the_journal_counts_it() {
        let row = |bytes| NewAudit {
            at: 1,
            by: Actor { name: "a".repeat(bytes - 2), ..Actor::default() }, // the details have two
            action: "",
            target: String::new(),
            details: json!({}),
        };
        let fact = || Encoded { at: 1, kind: "test", payload: vec![0; 10] };
        let key = || Key { flow: "f".into(), key: "k".into(), run: 1 };
        let most_rows = (0..MOST_ROWS - 2).map(|_| row(2)).collect();
        for (audit, over) in [(most_rows, 2), (vec![row(MOST_BYTES - 12), row(2)], 3)] {
            let store = Store::memory();
            store.take_over("node", "http://node.test", LEASE).await.unwrap().unwrap();
            let mut rows = Rows { facts: vec![fact()], keys: vec![key()], audit };
            assert!(rows.count() == MOST_ROWS || rows.bytes() == MOST_BYTES, "{} {}", rows.count(), rows.bytes());
            rows.audit.push(row(over));
            let facts = [NewFact { at: 1, kind: "test", payload: &rows.facts[0].payload }];
            let keys = [NewKey { flow: "f", key: "k", run: 1, generation: 1 }];
            let refused = store.append(1, 0, &facts, &keys, &rows.audit, LEASE).await;
            let counted = (rows.count(), rows.bytes());
            assert!(
                matches!(refused, Err(StoreError::TooBig { rows, bytes }) if (rows, bytes) == counted),
                "{refused:?}"
            );
            rows.audit.pop();
            assert_eq!(store.append(1, 0, &facts, &keys, &rows.audit, LEASE).await.unwrap(), 1);
        }
    }
}
