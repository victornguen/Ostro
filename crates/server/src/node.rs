//! A node's life: follow the journal, take the lease when it is free, lead, and after a term rebuild the state from
//! the journal before anything else.

use std::time::Duration;

use ostro_store::Store;
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, sleep, timeout};
use tracing::{error, info, warn};

use crate::hub::{Hub, Read};
use crate::leader::{self, LEASE, Term};
use crate::standby::{Follower, Next, Stop};

/// After a term that ended early, the node waits this long before it asks again, doubling up to `LONGEST_PAUSE`: a
/// batch that the journal refuses would come back with every takeover, and so would this node.
const PAUSE: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_secs(64);
/// Leading for less than this counts as failing to lead.
const STEADY: Duration = Duration::from_secs(60);

pub struct Node {
    pub url: String,
    pub shard: i16,
    /// Unique per process: the next leader ends this node's sessions by this name.
    pub holder: String,
    /// Where clients and agents reach this node.
    pub address: String,
    /// For everything but the leader's own writes.
    pub plain: Store,
    pub snapshots: Duration,
}

/// Returns only when told to stop, after a planned hand-off if it leads.
pub async fn run(node: Node, hub: &Hub, mut reads: mpsc::Receiver<Read>, mut stop: watch::Receiver<bool>) {
    let (seen, mut tail) = watch::channel(0);
    let listener = tokio::spawn(crate::standby::tail(node.plain.clone(), seen));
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
            let next = follower.follow(&node.plain, &mut tail, &mut reads, &mut stop, ask_after, node.snapshots);
            match next.await {
                Ok(Next::Stop) => break 'rebuild,
                Ok(Next::Ask) => {}
                Err(Stop::Fault(fault)) => break 'rebuild park(&fault, reads, &mut stop).await,
                Err(Stop::Store(error)) => warn!("cannot read the journal: {error}"),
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
            let result = leader::lead(term, &node.plain, follower, hub, &mut reads, &mut stop).await;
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
}

async fn take_over(node: &Node, asked_at: Instant) -> Option<Term> {
    // A fresh connection for every term: one whose batch timed out may still have a `COMMIT` waiting.
    let own = match Store::connect_as(&node.url, node.shard, &node.holder).await {
        Ok(own) => own,
        Err(error) => {
            warn!("cannot connect to take the lease: {error}");
            return None;
        }
    };
    // The takeover commits on its own, and a commit can wait without end for a synchronous standby.
    match timeout(LEASE, own.take_over(&node.holder, &node.address, LEASE)).await {
        Ok(Ok(Some(held))) => {
            info!(epoch = held.epoch, last_seq = held.last_seq, "took the lease");
            Some(Term { own, held, asked_at })
        }
        Ok(Ok(None)) => None,
        Ok(Err(error)) => {
            warn!("cannot take the lease: {error}");
            None
        }
        Err(_) => {
            warn!("taking the lease took too long");
            None
        }
    }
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

/// Three nodes in this process on a real Postgres: nothing outside the process can ask for a page yet.
#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests {
    use std::sync::Arc;

    use ostro_core::fact::{Data, Token, Value};
    use ostro_core::leader::{Input, Outcome};
    use ostro_core::model::RunId;
    use ostro_core::state::State;
    use ostro_proto::console::{self, SpanKind, remark::Why};
    use ostro_proto::v2::Agents;
    use serde_json::json;
    use sqlx::PgPool;
    use tokio::sync::oneshot;
    use tonic::Status;

    use super::*;
    use crate::hub::{Answer, Command, Leads, Reply};
    use crate::views::tests::{flow, task};

    async fn ask(hub: &Hub, read: impl FnOnce(Reply) -> Read) -> Result<Answer, Status> {
        let (reply, answer) = oneshot::channel();
        hub.reads.send(read(reply)).await.ok().unwrap();
        answer.await.unwrap()
    }

    async fn decide(hub: &Hub, input: Input) -> Answer {
        let (_, inbox) = hub.leader().unwrap();
        let (reply, answer) = oneshot::channel();
        inbox.send(Command { input, reply: Some(reply) }).await.ok().unwrap();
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
        match ask(hub, |reply| Read::RunPage { run, leads, reply }).await {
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
        let input = Input::Trigger { flow: "f".into(), key: key.into(), params: json!({}), existing: None };
        match decide(hub, input).await {
            Answer::Run { run, .. } => run,
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_standby_with_the_leaders_agents_shows_what_the_leader_shows() {
        let Ok(admin_url) = std::env::var("TEST_DATABASE_URL") else {
            assert!(std::env::var_os("CI").is_none(), "SKIPPED: TEST_DATABASE_URL is not set (and CI is set)");
            eprintln!("SKIPPED: TEST_DATABASE_URL is not set");
            return;
        };
        let admin = PgPool::connect(&admin_url).await.unwrap();
        let database = format!("ostro_test_server_pages_{}", std::process::id());
        let sql = |sql: String| sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&admin);
        sql(format!("drop database if exists {database} with (force)")).await.unwrap();
        sql(format!("create database {database}")).await.unwrap();
        let url = format!("{}/{database}", admin_url.rsplit_once('/').unwrap().0);

        let (mut hubs, mut nodes) = (Vec::new(), Vec::new());
        let (stop, stopping) = watch::channel(false);
        for number in 0..3 {
            let plain = Store::connect(&url, 0, 5).await.unwrap();
            plain.create().await.unwrap();
            let (reads, inbox) = mpsc::channel(10);
            let hub = Arc::new(Hub::new(reads));
            let name = format!("node{number}");
            let (url, snapshots) = (url.clone(), Duration::from_secs(300));
            let node = Node { url, shard: 0, holder: name.clone(), address: name, plain, snapshots };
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
        let up = |agent: &str| Input::AgentUp { agent: agent.into(), pool: "p".into(), capacity: 2, attempts: vec![] };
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
        sql(format!("drop database if exists {database} with (force)")).await.unwrap();
    }
}
