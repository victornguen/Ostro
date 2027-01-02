//! A node's life: follow the journal, take the lease when it is free, lead, and after a term rebuild the state from
//! the journal before anything else.

use std::sync::Arc;
use std::time::Duration;

use ostro_store::{Store, StoreError};
use tokio::sync::{Notify, mpsc, watch};
use tokio::time::{Instant, sleep, timeout_at};
use tracing::{error, info, warn};

use crate::hub::{Hub, Read};
use crate::keep::Keep;
use crate::leader::{self, LEASE, Term};
use crate::standby::{Follower, Next, Stop};

/// After a term that ended early, the node waits this long before it asks again, doubling up to `LONGEST_PAUSE`: a
/// batch that the journal refuses would come back with every takeover, and so would this node.
const PAUSE: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_secs(64);
/// Leading for less than this counts as failing to lead.
const STEADY: Duration = Duration::from_secs(60);
/// Between two tries to change the schema. A change that waits for a lock holds up the leader's writes for a moment
/// each time.
const CHANGE_AGAIN: Duration = Duration::from_secs(5);

pub struct Node {
    /// Where the leader connects for its own writes. `None`: `plain` is a journal in this process's memory, and the
    /// leader writes on that.
    pub url: Option<String>,
    pub shard: i16,
    /// Unique per process: the next leader ends this node's sessions by this name.
    pub holder: String,
    /// Where clients and agents reach this node.
    pub address: String,
    /// For everything but the leader's own writes.
    pub plain: Store,
    pub snapshots: Duration,
    pub keep: Keep,
}

/// Returns only when told to stop, after a planned hand-off if it leads.
pub async fn run(node: Node, hub: &Hub, mut reads: mpsc::Receiver<Read>, mut stop: watch::Receiver<bool>) {
    let (seen, mut tail) = watch::channel(0);
    let listener = tokio::spawn(crate::standby::tail(node.plain.clone(), seen));
    let lacking = Arc::new(Notify::new());
    let schema = tokio::spawn(keep_schema(node.plain.clone(), lacking.clone()));
    let (mut pause, mut ask_after) = (Duration::ZERO, Instant::now());
    'rebuild: loop {
        let mut follower = match Follower::load(&node.plain).await {
            Ok(follower) => follower,
            Err(Stop::Store(error)) => {
                warn!("cannot read the latest snapshot: {error}");
                sleep(PAUSE).await;
                continue;
            }
            Err(Stop::Fault(fault)) => break park(&fault, reads, &mut stop).await,
        };
        loop {
            let upkeep = (node.snapshots, &node.keep);
            let next = follower.follow(&node.plain, &mut tail, &mut reads, &mut stop, ask_after, upkeep);
            match next.await {
                Ok(Next::Stop) => break 'rebuild,
                Ok(Next::Ask) => {}
                Err(Stop::Fault(fault)) => break 'rebuild park(&fault, reads, &mut stop).await,
                Err(Stop::Store(error)) => warn!("cannot read the journal: {error}"),
            }
            // It would take the lease only to drop it, again and again, and keep an older node from leading.
            if node.plain.check_schema().await.is_err() {
                lacking.notify_one(); // the task says why
                ask_after = Instant::now() + PAUSE;
                continue;
            }
            let asked_at = Instant::now();
            let Some(term) = take_over(&node, asked_at).await else { continue };
            // Exactly the journal the lease names: the core decides from nothing else.
            match follower.catch_up(&node.plain, Some(term.held.last_seq)).await {
                Ok(()) => {}
                Err(Stop::Fault(fault)) => break 'rebuild park(&fault, reads, &mut stop).await,
                Err(Stop::Store(error)) => {
                    // The lease runs out by itself; the state is still the fold of committed facts.
                    warn!("cannot read the journal after taking the lease: {error}");
                    continue;
                }
            }
            let result = leader::lead(term, (&node.plain, &node.keep), follower, hub, &mut reads, &mut stop).await;
            hub.set_leader(None);
            match result {
                Ok(()) => break 'rebuild,
                Err(error) => warn!("stepped down: {error:#}"),
            }
            pause = if asked_at.elapsed() < STEADY { (pause * 2).clamp(PAUSE, LONGEST_PAUSE) } else { PAUSE };
            ask_after = Instant::now() + pause;
            // The state held facts that may never have been committed.
            continue 'rebuild;
        }
    }
    listener.abort();
    schema.abort();
}

/// Brings the schema up to date: at the start, and whenever the node finds it `lacking`. Beside the node's loop, which
/// follows and answers however long a change takes, and never under the lease.
async fn keep_schema(store: Store, lacking: Arc<Notify>) {
    loop {
        match store.check_schema().await {
            Ok(()) => {
                lacking.notified().await;
                continue;
            }
            Err(lacks @ StoreError::Lacks(_)) => {
                info!("this node changes the schema, and does not lead before that is done: {lacks}");
                let start = Instant::now();
                // Tried again without another look, which the pool's connections may be too dead for.
                while let Err(error) = store.migrate().await {
                    warn!("this node cannot lead, and tries again: {lacks}: {error}");
                    sleep(CHANGE_AGAIN).await;
                }
                info!(took = ?start.elapsed(), "the schema is up to date");
            }
            Err(error) => {
                warn!("cannot read what the schema has: {error}");
                sleep(CHANGE_AGAIN).await;
            }
        }
    }
}

async fn take_over(node: &Node, asked_at: Instant) -> Option<Term> {
    let taking = async {
        // A fresh connection for every term: one whose batch timed out may still have a `COMMIT` waiting.
        let own = match &node.url {
            Some(url) => match Store::connect_as(url, node.shard, &node.holder).await {
                Ok(own) => own,
                Err(error) => {
                    warn!("cannot connect to take the lease: {error}");
                    return None;
                }
            },
            None => node.plain.clone(),
        };
        match own.take_over(&node.holder, &node.address, LEASE).await {
            Ok(Some(held)) => {
                info!(epoch = held.epoch, last_seq = held.last_seq, "took the lease");
                Some(Term { own, held, asked_at })
            }
            Ok(None) => None,
            Err(error) => {
                warn!("cannot take the lease: {error}");
                None
            }
        }
    };
    // The term counts from `asked_at`, so a lease taken later than this would leave no time to lead. And the takeover's
    // commit can wait without end for a synchronous standby.
    timeout_at(asked_at + LEASE, taking).await.unwrap_or_else(|_| {
        warn!("taking the lease took too long");
        None
    })
}

/// The node stops following and never leads, but keeps serving as a gateway until it is told to stop.
async fn park(fault: &str, reads: mpsc::Receiver<Read>, stop: &mut watch::Receiver<bool>) {
    error!("stopped following the journal and will not lead: {fault}");
    drop(reads); // reads are refused from now on
    stopped(stop).await;
}

/// Returns once the node is told to stop. Holds nothing across awaits, so the futures that wait for it stay `Send`.
pub async fn stopped(stop: &mut watch::Receiver<bool>) {
    drop(stop.wait_for(|stop| *stop).await);
}

/// Nodes in this process on a real Postgres, asked without the listener, which has tests of its own.
#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
pub mod tests {
    use ostro_core::fact::{self, Data, Fact, Token, Value};
    use ostro_core::leader::{Input, Outcome};
    use ostro_core::model::RunId;
    use ostro_core::state::State;
    use ostro_proto::console::{self, SpanKind, remark::Why};
    use ostro_proto::v2::Agents;
    use ostro_store::NewFact;
    use serde_json::json;
    use sqlx::PgPool;
    use tokio::sync::oneshot;
    use tokio::time::timeout;
    use tonic::Status;

    use super::*;
    use crate::hub::{Answer, Command, Leads, Reply};
    use crate::views::tests::{flow, task};

    /// A database of the test's own.
    pub struct Scratch {
        admin: PgPool,
        name: String,
        pub url: String,
    }

    impl Scratch {
        pub async fn new(name: &str) -> Option<Self> {
            let Ok(admin_url) = std::env::var("TEST_DATABASE_URL") else {
                assert!(std::env::var_os("CI").is_none(), "SKIPPED: TEST_DATABASE_URL is not set (and CI is set)");
                eprintln!("SKIPPED: TEST_DATABASE_URL is not set");
                return None;
            };
            let name = format!("ostro_test_server_{name}_{}", std::process::id());
            let url = format!("{}/{name}", admin_url.rsplit_once('/').unwrap().0);
            let scratch = Self { admin: PgPool::connect(&admin_url).await.unwrap(), name, url };
            scratch.drop().await;
            scratch.sql(format!("create database {}", scratch.name)).await;
            Some(scratch)
        }

        async fn sql(&self, sql: String) {
            sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&self.admin).await.unwrap();
        }

        pub async fn drop(&self) {
            self.sql(format!("drop database if exists {} with (force)", self.name)).await;
        }

        pub async fn store(&self) -> Store {
            let store = Store::connect(&self.url, 0, 5).await.unwrap();
            store.create().await.unwrap();
            store
        }
    }

    async fn ask(hub: &Hub, read: impl FnOnce(Reply) -> Read) -> Result<Answer, Status> {
        let (reply, answer) = oneshot::channel();
        hub.reads.send(read(reply)).await.ok().unwrap();
        answer.await.unwrap()
    }

    async fn decide(hub: &Hub, input: Input) -> Answer {
        let (_, inbox) = hub.leader().unwrap();
        let (reply, answer) = oneshot::channel();
        inbox.send(Command { input, reply: Some(reply), session: None, by: None }).await.ok().unwrap();
        answer.await.unwrap().unwrap()
    }

    async fn state(hub: &Hub) -> (i64, State) {
        match ask(hub, |reply| Read::State { reply }).await {
            Ok(Answer::State { seq, json }) => (seq, serde_json::from_str(&json).unwrap()),
            other => panic!("{other:?}"),
        }
    }

    async fn agents(hub: &Hub) -> Arc<Agents> {
        match ask(hub, |reply| Read::Agents { reply }).await {
            Ok(Answer::Agents(agents)) => Arc::new(agents),
            other => panic!("{other:?}"),
        }
    }

    /// With what the leader itself said of its agents.
    fn told(agents: &Arc<Agents>) -> Leads {
        Leads { epoch: Some(agents.epoch), agents: Some(agents.clone()) }
    }

    async fn overview(hub: &Hub, leads: Leads) -> console::Overview {
        match ask(hub, |reply| Read::Overview { leads, reply }).await {
            Ok(Answer::Overview(overview)) => (*overview).clone(),
            other => panic!("{other:?}"),
        }
    }

    async fn pages(hub: &Hub, leads: Leads, run: RunId) -> (console::FlowPage, console::RunPage) {
        let given = leads.clone();
        let flow = match ask(hub, |reply| Read::Flow { flow: "f".into(), leads: given, reply }).await {
            Ok(Answer::Flow(Some(page))) => page,
            other => panic!("{other:?}"),
        };
        match ask(hub, |reply| Read::RunPage { run, specs_of: String::new(), leads, reply }).await {
            Ok(Answer::RunPage(Some(page))) => (flow, page),
            other => panic!("{other:?}"),
        }
    }

    /// What the remarks of a page say of the room in a pool: whether it is known, and the agents connected.
    fn waits<'a>(remarks: impl Iterator<Item = &'a Option<console::Remark>>) -> Vec<(bool, u32)> {
        let wait = |remark: &Option<console::Remark>| match remark.as_ref()?.why.as_ref()? {
            Why::PoolWait(wait) => Some((wait.known, wait.connected)),
            _ => None,
        };
        remarks.filter_map(wait).collect()
    }

    /// The task's agent accepts it, which starts it.
    async fn accept(hub: &Hub, run: RunId, position: u16) -> (String, Token) {
        let (_, state) = state(hub).await;
        let task = state.task(run, position).unwrap();
        let (agent, token) = (task.agent.clone().unwrap(), task.token.unwrap());
        decide(hub, Input::Accepted { agent: agent.clone(), token }).await;
        (agent, token)
    }

    async fn trigger(hub: &Hub, key: &str) -> RunId {
        let input =
            Input::Trigger { flow: "f".into(), key: key.into(), params: json!({}), existing: None, partition: None };
        match decide(hub, input).await {
            Answer::Run { run, .. } => run,
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_standby_with_the_leaders_agents_shows_what_the_leader_shows() {
        let Some(scratch) = Scratch::new("pages").await else { return };
        let (mut hubs, mut nodes) = (Vec::new(), Vec::new());
        let (stop, stopping) = watch::channel(false);
        for number in 0..3 {
            let plain = scratch.store().await;
            let (reads, inbox) = mpsc::channel(10);
            let hub = Arc::new(Hub::new(reads));
            let name = format!("node{number}");
            let (url, snapshots) = (Some(scratch.url.clone()), Duration::from_secs(300));
            let node =
                Node { url, shard: 0, holder: name.clone(), address: name, plain, snapshots, keep: Keep::default() };
            hubs.push(hub.clone());
            let stopping = stopping.clone();
            nodes.push(tokio::spawn(async move { run(node, &hub, inbox, stopping).await }));
        }
        let deadline = Instant::now() + Duration::from_secs(30);
        let leading = loop {
            if let Some(leading) = hubs.iter().position(|hub| hub.leader().is_some()) {
                break leading;
            }
            assert!(Instant::now() < deadline, "nobody leads");
            sleep(Duration::from_millis(20)).await;
        };
        let leader = hubs.remove(leading);

        for name in ["attempt-times", "failure-cause"] {
            decide(&leader, Input::EnableFeature { name: name.into() }).await;
        }
        decide(&leader, Input::SetLimit { name: "x".into(), capacity: 2 }).await;
        let after = json!({"after": ["a"], "limits": [{"name": "x", "weight": 2}]});
        let tasks = [task("a", json!({"lease_ms": 600_000})), task("b", after)];
        decide(&leader, Input::PutFlow(flow("f", &tasks, json!({"max_active_runs": 4})))).await;
        let up = |agent: &str| Input::AgentUp {
            agent: agent.into(),
            pool: "p".into(),
            capacity: 2,
            build: Default::default(),
            attempts: vec![],
        };
        decide(&leader, up("v")).await;
        decide(&leader, up("w")).await;
        let outputs = || vec![Data { name: "return".into(), value: Value::Inline(json!(1)) }];
        let result = |(agent, token), outcome| Input::Result { agent, token, outcome };

        // One ended, after a retry; one with a task that runs on an agent that is then cut off; one that just runs.
        let ended = trigger(&leader, "ended").await;
        let reason = "ValueError: x".to_owned();
        let failure = result(accept(&leader, ended, 0).await, Outcome::Failure { retry: true, infra: false, reason });
        decide(&leader, failure).await;
        for position in [0, 1] {
            let success = result(accept(&leader, ended, position).await, Outcome::Success { outputs: outputs() });
            decide(&leader, success).await;
        }
        let silent = trigger(&leader, "silent").await;
        let (cut, _) = accept(&leader, silent, 0).await;
        let runs = trigger(&leader, "runs").await;
        accept(&leader, runs, 0).await;
        decide(&leader, Input::AgentCut { agent: cut }).await;
        for key in ["ready", "sent", "queued"] {
            trigger(&leader, key).await;
        }

        for standby in &hubs {
            let refused = ask(standby, |reply| Read::Agents { reply }).await.unwrap_err();
            assert!(ostro_proto::is_standby(&refused), "{refused}");
            let (known, mut led, mut followed) = loop {
                let known = agents(&leader).await;
                // What a leader is given of its own agents is ignored: it knows better.
                let led = overview(&leader, Leads { agents: Some(Arc::default()), ..told(&known) }).await;
                let followed = overview(standby, told(&known)).await;
                let seqs = [&led, &followed].map(|overview| overview.head.as_ref().unwrap().seq);
                if seqs == [state(&leader).await.0; 2] {
                    break (known, led, followed);
                }
                assert!(Instant::now() < deadline, "the standby does not catch up: {seqs:?}");
                sleep(Duration::from_millis(50)).await;
            };
            let heads = [&mut led, &mut followed].map(|overview| overview.head.take().unwrap());
            for head in heads {
                assert!(head.agents_known && head.as_of_ms > 0 && head.time_ms > 0, "{head:?}");
                assert_eq!(head.features, ["failure-cause", "attempt-times"]);
            }
            assert_eq!(led, followed);
            // Not two empty pages: every part of it has something to differ in.
            assert_eq!((led.runs.len(), led.ended.len(), led.limits.len(), led.flows.len()), (5, 1, 1, 1));
            assert_eq!((led.runs[0].run, led.runs[0].rank), (silent, console::Rank::AgentSilent as u32));
            assert!(led.pools[0].agents.iter().any(|agent| agent.presumed_gone_ms.is_some()), "{:?}", led.pools);

            for run in [silent, ended] {
                let mut pairs = [pages(&leader, told(&known), run).await, pages(standby, told(&known), run).await];
                for (flow, page) in &mut pairs {
                    (flow.head, page.head) = (None, None);
                }
                assert_eq!(pairs[0], pairs[1]);
            }
            let (_, page) = pages(standby, told(&known), ended).await;
            let spans = &page.tasks[0].spans;
            assert_eq!(
                spans.iter().map(console::Span::kind).collect::<Vec<_>>(),
                [SpanKind::Failed, SpanKind::Succeeded]
            );
            assert!(spans.iter().all(|span| span.from_ms.is_some() && span.to_ms.is_some()), "{spans:?}");
            assert_eq!(page.tasks[0].since_ms, spans[1].to_ms, "the state's own time, on a node that follows");
            let (_, page) = pages(standby, told(&known), silent).await;
            assert!(page.tasks[0].since_ms.is_some_and(|since| since > 0), "{page:?}");

            // Right after one another, so from what was kept if that were allowed. A page never knows the agents and
            // not the room of a pool, or the reverse, and never shows those of a leader its reader does not mean.
            let waiting = led.runs.iter().find(|row| !waits([&row.remark].into_iter()).is_empty()).unwrap().run;
            let epoch = Some(known.epoch + 1);
            let next = Arc::new(Agents { epoch: known.epoch + 1, ..Default::default() });
            let another = || Leads { epoch, agents: None };
            for (hub, leads, seen) in [
                (standby, told(&known), (true, 1)),
                (standby, another(), (false, 0)),
                (standby, told(&next), (true, 0)),
                (standby, told(&known), (true, 1)),
                (standby, Leads::default(), (false, 0)),
                (&leader, told(&known), (true, 1)),
                (&leader, another(), (false, 0)),
                (&leader, told(&next), (true, 0)),
                (&leader, Leads::default(), (false, 0)),
            ] {
                let overview = overview(hub, leads.clone()).await;
                let (flow, page) = pages(hub, leads, waiting).await;
                assert_eq!([overview.head, flow.head, page.head].map(|head| head.unwrap().agents_known), [seen.0; 3]);
                assert_eq!(waits(overview.runs.iter().map(|row| &row.remark)), [seen], "{:?}", overview.runs);
                assert_eq!(waits(page.tasks.iter().map(|task| &task.remark)), [seen], "{:?}", page.tasks);
            }
        }

        stop.send_replace(true);
        for node in nodes {
            node.await.unwrap();
        }
        scratch.drop().await;
    }

    #[tokio::test]
    async fn a_follower_with_reads_waiting_folds_the_journal_first() {
        let Some(scratch) = Scratch::new("busy").await else { return };
        let plain = scratch.store().await;
        plain.keep_partitions().await.unwrap();
        let own = Store::connect_as(&scratch.url, 0, "holder").await.unwrap();
        let held = own.take_over("holder", "http://node.test", LEASE).await.unwrap().unwrap();
        let mut follower = Follower::load(&plain).await.unwrap();
        let (kind, payload) = fact::encode(&Fact::LimitSet { at: held.now, name: "x".into(), capacity: 1 }).unwrap();
        let (fact, lasts) = (NewFact { at: held.now, kind, payload: &payload }, Duration::from_millis(1));
        own.append(held.epoch, 0, &[fact], &[], &[], lasts).await.unwrap();

        let (reads, mut waiting) = mpsc::channel(10);
        let answers = asks::<10>(&reads);
        let ((_seen, mut tail), (_stop, mut stopping)) = (watch::channel(0), watch::channel(false));
        // The journal is held for a moment, so that the lease question is due when the follower first looks around.
        let other = PgPool::connect(&scratch.url).await.unwrap();
        let mut lock = other.begin().await.unwrap();
        sqlx::raw_sql("lock table fact").execute(&mut *lock).await.unwrap();
        let held = async {
            sleep(Duration::from_millis(100)).await;
            lock.commit().await.unwrap();
        };
        let (now, long, keep) = (Instant::now(), Duration::from_secs(300), Keep::default());
        let follow = follower.follow(&plain, &mut tail, &mut waiting, &mut stopping, now, (long, &keep));
        let (next, ()) = tokio::join!(timeout(Duration::from_secs(10), follow), held);
        assert!(matches!(next, Ok(Ok(Next::Ask))), "the lease is free");
        let answered: Vec<_> = answers.into_iter().filter_map(|mut answer| answer.try_recv().ok()).collect();
        assert!(answered.len() < 5, "{} reads were answered before the lease was asked for", answered.len());
        for answer in answered {
            let Ok(Answer::State { seq, .. }) = answer else { panic!("another answer") };
            assert_eq!(seq, 1, "it was answered from before the fact");
        }
        scratch.drop().await;
    }

    #[tokio::test]
    async fn a_follower_that_has_not_read_the_journal_yet_does_so_before_it_answers() {
        let Some(scratch) = Scratch::new("first").await else { return };
        let plain = scratch.store().await;
        plain.keep_partitions().await.unwrap();
        // A lease that cannot run out under the test, however slow the machine: `follow` would end to ask for it.
        let lease = Duration::from_secs(300);
        let own = Store::connect_as(&scratch.url, 0, "holder").await.unwrap();
        let held = own.take_over("holder", "http://node.test", lease).await.unwrap().unwrap();
        let mut follower = Follower::load(&plain).await.unwrap();
        let (kind, payload) = fact::encode(&Fact::LimitSet { at: held.now, name: "x".into(), capacity: 1 }).unwrap();
        own.append(held.epoch, 0, &[NewFact { at: held.now, kind, payload: &payload }], &[], &[], lease).await.unwrap();
        for seq in answered::<3>(&mut follower, &plain, Duration::ZERO, Duration::from_secs(30)).await {
            assert_eq!(seq, 1, "it was answered from the state it had loaded");
        }
        scratch.drop().await;
    }

    /// Every question about the lease outlasts the pause between two, so the next one is always due.
    #[tokio::test]
    async fn a_follower_on_a_slow_database_still_answers() {
        let Some(scratch) = Scratch::new("slow").await else { return };
        let plain = scratch.store().await;
        let own = Store::connect_as(&scratch.url, 0, "holder").await.unwrap();
        own.take_over("holder", "http://node.test", Duration::from_secs(300)).await.unwrap().unwrap();
        let other = PgPool::connect(&scratch.url).await.unwrap();
        let slow = "alter table core_lease rename to lease;
                    create view core_lease as select lease.* from lease, pg_sleep(0.15)";
        sqlx::raw_sql(slow).execute(&other).await.unwrap();
        let start = Instant::now();
        assert!(plain.leader().await.unwrap().is_some() && start.elapsed() >= Duration::from_millis(150));
        let mut follower = Follower::load(&plain).await.unwrap();
        // Asked during the first question, and answered one after each: 1.5 s in all.
        answered::<10>(&mut follower, &plain, Duration::from_millis(50), Duration::from_secs(30)).await;
        scratch.drop().await;
    }

    #[tokio::test]
    async fn a_follower_whose_database_is_gone_goes_on_and_answers() {
        let Some(scratch) = Scratch::new("gone").await else { return };
        let plain = scratch.store().await;
        let mut follower = Follower::load(&plain).await.unwrap();
        scratch.drop().await;
        answered::<3>(&mut follower, &plain, Duration::from_millis(50), Duration::from_secs(60)).await;
    }

    /// Asks `N` times at once.
    fn asks<const N: usize>(reads: &mpsc::Sender<Read>) -> [oneshot::Receiver<Result<Answer, Status>>; N] {
        [(); N].map(|()| {
            let (reply, answer) = oneshot::channel();
            reads.try_send(Read::State { reply }).ok().unwrap();
            answer
        })
    }

    /// Follows, with the lease question due from the start, until `N` reads are answered: the seq of each. They are
    /// asked at once after `pause`; without one they are there before the follower first looks.
    async fn answered<const N: usize>(
        follower: &mut Follower,
        store: &Store,
        pause: Duration,
        within: Duration,
    ) -> Vec<i64> {
        let (reads, mut waiting) = mpsc::channel(N);
        let ((_seen, mut tail), (stop, mut stopping)) = (watch::channel(0), watch::channel(false));
        let (now, long, keep) = (Instant::now(), Duration::from_secs(300), Keep::default());
        let early = pause.is_zero().then(|| asks::<N>(&reads));
        let follow = follower.follow(store, &mut tail, &mut waiting, &mut stopping, now, (long, &keep));
        let asked = async {
            sleep(pause).await;
            let mut seqs = vec![];
            for answer in early.unwrap_or_else(|| asks::<N>(&reads)) {
                let Ok(Answer::State { seq, .. }) = answer.await.unwrap() else { panic!("another answer") };
                seqs.push(seq);
            }
            stop.send_replace(true);
            seqs
        };
        let both = async { tokio::join!(follow, asked) };
        let (next, seqs) = timeout(within, both).await.expect("reads were left waiting");
        assert!(matches!(next, Ok(Next::Stop)));
        seqs
    }

    /// On one thread: whenever the follower waits for the journal, another commit is heard of.
    #[tokio::test]
    async fn commits_that_never_pause_do_not_keep_a_followers_readers_waiting() {
        let Some(scratch) = Scratch::new("steady").await else { return };
        let plain = scratch.store().await;
        let mut follower = Follower::load(&plain).await.unwrap();
        let ((seen, mut tail), (stop, mut stopping)) = (watch::channel(0), watch::channel(false));
        let (reads, mut waiting) = mpsc::channel(1);
        let (reply, answer) = oneshot::channel();
        reads.try_send(Read::State { reply }).ok().unwrap();
        seen.send_replace(1); // or the read could be answered before the first commit is heard of
        let later = Instant::now() + Duration::from_secs(300);
        let commits = async {
            loop {
                seen.send_modify(|seq| *seq += 1);
                tokio::task::yield_now().await;
            }
        };
        let asked = async {
            let answer = timeout(Duration::from_secs(30), answer).await;
            stop.send_replace(true);
            assert!(answer.expect("no answer").unwrap().is_ok());
        };
        let keep = Keep::default();
        let follow =
            follower.follow(&plain, &mut tail, &mut waiting, &mut stopping, later, (Duration::from_secs(300), &keep));
        tokio::select! {
            _ = async { tokio::join!(follow, asked) } => {}
            () = commits => {}
        }
        scratch.drop().await;
    }

    /// Behind the node's own look before it asks: whatever changed since, a term that lacks a change ends at once.
    #[tokio::test]
    async fn a_term_ends_at_once_if_the_schema_lacks_a_change() {
        let Some(scratch) = Scratch::new("lacks").await else { return };
        let plain = scratch.store().await;
        let own = Store::connect_as(&scratch.url, 0, "holder").await.unwrap();
        let asked_at = Instant::now();
        let held = own.take_over("holder", "http://node.test", LEASE).await.unwrap().unwrap();
        let follower = Follower::load(&plain).await.unwrap();
        let db = PgPool::connect(&scratch.url).await.unwrap();
        sqlx::raw_sql("drop table fact_archive; delete from schema_change where version = 2")
            .execute(&db)
            .await
            .unwrap();
        let (reads, mut inbox) = mpsc::channel(1);
        let (hub, (_stop, mut stopping)) = (Hub::new(reads), watch::channel(false));
        let term = Term { own, held, asked_at };
        let keep = Keep::default();
        let led = leader::lead(term, (&plain, &keep), follower, &hub, &mut inbox, &mut stopping);
        let error = timeout(LEASE, led).await.expect("it leads").unwrap_err();
        assert_eq!(error.to_string(), "the schema lacks what this build needs: 0002 fact archive");
        assert!(hub.leader().is_none());
        scratch.drop().await;
    }

    /// The term would be over before it began.
    #[tokio::test]
    async fn a_takeover_is_given_up_when_its_lease_would_have_run_out_wherever_it_is() {
        // It connects, and nobody ever answers.
        let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Some(format!("postgres://o:o@{}/o", silent.local_addr().unwrap()));
        let (name, snapshots) = ("node".to_owned(), Duration::from_secs(300));
        let plain = Store::memory();
        let node = Node { url, shard: 0, holder: name.clone(), address: name, plain, snapshots, keep: Keep::default() };
        let asked_at = Instant::now();
        sleep(LEASE - Duration::from_secs(1)).await;
        let late = Instant::now();
        assert!(take_over(&node, asked_at).await.is_none());
        assert!(late.elapsed() < Duration::from_secs(2), "{:?}", late.elapsed());
    }

    /// Guards the node's own loop: a takeover that fails neither parks nor ends the node. It says nothing of the order
    /// in which a follower takes what is due.
    #[tokio::test]
    async fn a_node_that_cannot_take_the_free_lease_still_answers() {
        let Some(scratch) = Scratch::new("refused").await else { return };
        let (reads, inbox) = mpsc::channel(10);
        let (hub, (stop, stopping)) = (Arc::new(Hub::new(reads)), watch::channel(false));
        let node = Node {
            url: Some(format!("{}_missing", scratch.url)),
            shard: 0,
            holder: "node".into(),
            address: "http://node.test".into(),
            plain: scratch.store().await,
            snapshots: Duration::from_secs(300),
            keep: Keep::default(),
        };
        let running = tokio::spawn({
            let hub = hub.clone();
            async move { run(node, &hub, inbox, stopping).await }
        });
        for _ in 0..3 {
            timeout(Duration::from_secs(10), state(&hub)).await.expect("no answer");
        }
        assert!(hub.leader().is_none());
        stop.send_replace(true);
        running.await.unwrap();
        scratch.drop().await;
    }
}
