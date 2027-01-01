//! Keeps run history: a loop in every server that reads the committed facts of the journal and has them written as rows
//! into the history database. One server at a time does it for a shard, the one whose session has the lock there; the
//! others go on asking for it. Nothing here decides anything, and nothing that decides waits for it.
// ponytail: it shares the servers' threads and their connections to the journal. Make it a deployment of its own when
// it costs them. A first catch-up goes as fast as it can: give it a pause between pages if that is felt.

use std::collections::HashSet;
use std::time::Duration;

use anyhow::Context;
use ostro_core::fact::{self, Feature};
use ostro_core::ir::Flow;
use ostro_store::{Entry, History, Page, Projector, Store, StoreError};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use tracing::{error, info, warn};

use crate::standby::{self, Follower, PAGE, POLL, Stop};

/// Between two tries, after an error or while another server has the lock.
const AGAIN: Duration = Duration::from_secs(5);
/// The longest that one step may take. The projector waits without end for a host that vanished, and a server that no
/// longer reaches the journal must not keep the lock from those that do. A first migration, or a page of small facts,
/// takes well under a second, and a page is bounded in facts and in bytes. What a longer limit costs is only how late
/// history may be.
// ponytail: what needs longer is cut off, leaves nothing behind, and is begun again for ever. A later migration over a
// large history could: give that a limit of its own.
const LONGEST: Duration = Duration::from_secs(60);

/// Returns only when the journal holds what this binary cannot read, or is not the one that history was made from. The
/// server goes on without it, and one of a newer binary can take the lock.
///
/// `journal` is the node's own pool, of which this holds one connection at most, while a page or a snapshot is read,
/// and none while history is written, so a slow history database takes no more. Beside it there is one that listens,
/// but not while another server has the lock. The leader's commits have a connection of their own.
pub async fn run(journal: Store, history: History) {
    // An error is heard once in each outage. Not with a pace: that would let the same words through at every try.
    let mut heard = HashSet::new();
    loop {
        match project(&journal, &history, &mut heard).await {
            // Another server has the lock: the database answers, so the outage is over for this one too.
            Ok(()) => heard.clear(),
            Err(error) => {
                if let Some(Stop::Fault(fault)) = error.downcast_ref() {
                    return error!("this server writes no more history until it is started again: {fault}");
                }
                let error = error.to_string();
                if !heard.contains(&error) {
                    warn!("cannot write history, and goes on trying: {error}");
                    heard.insert(error);
                }
            }
        }
        sleep(AGAIN).await;
    }
}

/// Without an error it returns only because another server has the lock. A projector is dropped with whatever error
/// there was: it may no longer know where history ends.
async fn project(journal: &Store, history: &History, heard: &mut HashSet<String>) -> anyhow::Result<()> {
    let Some(mut projector) = within(history.projector()).await? else { return Ok(()) };
    // Read after the cursor, or a fact that is written in between would look like a journal that is behind.
    let end = within(journal.last_seq()).await?;
    if end < projector.cursor() {
        let fault = format!(
            "history is at seq {}, but the journal ends at {end}: it is another journal, or was set back",
            projector.cursor()
        );
        return Err(Stop::Fault(fault).into());
    }
    let (seen, mut moved) = watch::channel(end);
    let mut tail = JoinSet::new(); // ends its task when it is dropped
    tail.spawn(standby::tail(journal.clone(), seen));
    while write(journal, &mut projector).await? {}
    // The outage, if there was one, is over: the next one is to be heard of again.
    heard.clear();
    info!(seq = projector.cursor(), "this server writes history, which has caught up with the journal");
    loop {
        tokio::select! {
            Ok(()) = moved.changed() => {}
            () = sleep(POLL) => {}
        }
        while write(journal, &mut projector).await? {}
    }
}

async fn within<T, E>(work: impl Future<Output = Result<T, E>>) -> anyhow::Result<T>
where
    anyhow::Error: From<E>,
{
    Ok(timeout(LONGEST, work).await.with_context(|| format!("no answer within {LONGEST:?}"))??)
}

/// Writes the next page of the journal. `false`: there is none yet.
///
/// A flow's older version leaves history with its last run, and the journal does not say again that it is registered
/// when it is made current and has a run. So the page is written anew with the versions of the whole state, which keeps
/// them all. To fold that takes as long as the start of a node, so it has no limit as a step has, and the history's lock is
/// held meanwhile; it is rare. Were the version not in the state either, which no journal can bring about, each try would
/// load the whole state again.
async fn write(journal: &Store, projector: &mut Projector) -> anyhow::Result<bool> {
    let error = match within(step(journal, projector, &[])).await {
        Err(error) if matches!(error.downcast_ref(), Some(Stop::Store(StoreError::NoVersion))) => error,
        written => return written,
    };
    info!("{error}: it is put back");
    let mut follower = Follower::load(journal).await?;
    if follower.applied < projector.cursor() {
        follower.catch_up(journal, Some(projector.cursor())).await?;
    }
    let versions: Vec<&Flow> = follower.state.flows().values().flat_map(|entry| entry.versions.values()).collect();
    within(step(journal, projector, &versions)).await
}

/// As [`write`], with these versions of flows at hand.
async fn step(journal: &Store, projector: &mut Projector, versions: &[&Flow]) -> Result<bool, Stop> {
    let Page { before, facts: page } = journal.read_page(projector.cursor(), PAGE).await?;
    let Some(first) = page.first() else { return Ok(false) };
    // Looked at with every page: a journal that was set back is soon longer than history again, and this server may
    // have had the lock all the while. What the journal let go of tells nothing, and is not there right after a gap.
    if before.is_some_and(|at| at != projector.time()) {
        let cursor = projector.cursor();
        let fault = format!(
            "the journal's seq {cursor} is not the fact that history read: it is another journal, or was set back"
        );
        return Err(Stop::Fault(fault));
    }
    if first.seq > projector.cursor() + 1 {
        skip(journal, projector, first).await?;
    }
    let (mut facts, mut fault) = (Vec::with_capacity(page.len()), None);
    for (seq, entry) in (projector.cursor() + 1..).zip(&page) {
        if entry.seq != seq {
            fault = Some(format!("seq {} follows seq {}", entry.seq, seq - 1));
            break;
        }
        match fact::decode(&entry.kind, &entry.payload) {
            Ok(fact) => facts.push(fact),
            Err(error) => {
                fault = Some(format!("seq {seq}: {error}"));
                break;
            }
        }
    }
    // The facts before it are good, and a newer binary goes on right at it.
    projector.apply_with(&facts, versions).await?;
    fault.map_or(Ok(true), |fault| Err(Stop::Fault(fault)))
}

/// Goes on at `first`, the first fact after the cursor that the journal still has.
async fn skip(journal: &Store, projector: &mut Projector, first: &Entry) -> Result<(), Stop> {
    let (cursor, next) = (projector.cursor(), first.seq);
    // A journal of one shard lets go of its oldest facts only: if it has older ones than this, those between were
    // lost. ponytail: shards that share a database share its partitions by day, so one of them may keep old facts
    // around a hole; that reads as a loss here and stops this shard's history. To be told apart when shards are built.
    if journal.read_after(0, 1).await?.first().is_some_and(|oldest| oldest.seq < next) {
        return Err(Stop::Fault(format!("seq {next} follows seq {cursor}, and the journal has older facts")));
    }
    // The versions that were registered in the gap, without which later runs could not name their tasks.
    let Follower { state, applied, .. } = Follower::load(journal).await?;
    if applied + 1 < next {
        return Err(Stop::Fault(format!("the journal begins at seq {next}, and no snapshot covers what was before")));
    }
    let flows: Vec<&Flow> = state.flows().values().flat_map(|entry| entry.versions.values()).collect();
    // Of the snapshot's moment, which is mostly later than `next`: the store takes that into account.
    let causes = state.enabled(Feature::FailureCause);
    projector.skip_to(next, first.at, &flows, causes).await?;
    warn!(
        from = cursor + 1,
        to = next - 1,
        "the journal let go of these facts before history read them: runs of that time are missing from it"
    );
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use ostro_core::fact::{Cause, Fact, RunEnd, Token, Trigger};
    use ostro_core::model::{Ms, RunId};
    use ostro_core::state::State;
    use ostro_store::{Blame, MOST_BYTES, NewFact, Wanted};
    use serde_json::json;
    use sqlx::PgPool;
    use tokio::net::TcpListener;
    use tokio::time::Instant;

    use super::*;
    use crate::node::tests::Scratch;
    use crate::views::tests::{flow, task};

    /// A journal that the test writes, and a history database.
    struct Kept {
        journal: Scratch,
        history: Scratch,
        plain: Store,
        /// The leader's.
        own: Store,
        epoch: i64,
        /// The time of every fact.
        at: Ms,
        seq: i64,
        state: State,
    }

    impl Kept {
        async fn new(name: &str) -> Option<Self> {
            let journal = Scratch::new(name).await?;
            let history = Scratch::new(&format!("{name}_history")).await?;
            let plain = journal.store().await;
            plain.keep_partitions().await.unwrap();
            let own = Store::connect_as(&journal.url, 0, "holder").await.unwrap();
            let held = own.take_over("holder", "http://node.test", Duration::from_secs(300)).await.unwrap().unwrap();
            let state = State::default();
            Some(Self { journal, history, plain, own, epoch: held.epoch, at: held.now, seq: 0, state })
        }

        async fn add(&mut self, facts: &[Fact]) {
            for fact in facts {
                self.state.fold(fact).unwrap();
                let (kind, payload) = fact::encode(fact).unwrap();
                self.write(kind, &payload).await;
            }
        }

        async fn write(&mut self, kind: &str, payload: &[u8]) {
            let fact = NewFact { at: self.at, kind, payload };
            self.seq =
                self.own.append(self.epoch, self.seq, &[fact], &[], &[], Duration::from_secs(300)).await.unwrap();
        }

        /// Flow `f` of one task `a`: 2 facts.
        fn flow(&self) -> [Fact; 2] {
            let (at, flow) = (self.at, flow("f", &[task("a", json!({}))], json!({})));
            [Fact::FlowRegistered { at, flow }, Fact::FlowActivated { at, flow: "f".into(), version: "1".into() }]
        }

        /// A whole run of it: 7 facts.
        fn run(&self, run: RunId) -> [Fact; 7] {
            let (at, token) = (self.at, Token { run, task: 0, attempt: 1, nonce: 1 });
            let created = Fact::RunCreated {
                at,
                run,
                flow: "f".into(),
                version: "1".into(),
                key: format!("k{run}"),
                partition: None,
                generation: 1,
                params: json!({}),
                trigger: Trigger::Manual,
            };
            [
                created,
                Fact::RunStarted { at, run },
                Fact::TaskReady { at, run, task: 0 },
                Fact::TaskAssigned { at, token, agent: "w".into() },
                Fact::TaskRunning { at, run, task: 0 },
                Fact::TaskSucceeded { at, token, outputs: vec![] },
                Fact::RunFinished { at, run, end: RunEnd::Succeeded },
            ]
        }

        async fn lose(&self, seqs: &str) {
            self.sql(format!("delete from fact where {seqs}")).await;
        }

        /// Of the journal.
        async fn sql(&self, sql: String) {
            let journal = PgPool::connect(&self.journal.url).await.unwrap();
            sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&journal).await.unwrap();
        }

        /// As a restore to an earlier moment leaves the journal, whose state was this then. What is written from now
        /// on is of a later time.
        async fn set_back(&mut self, seq: i64, state: State) {
            self.sql(format!("delete from fact where seq > {seq}; update core_lease set last_seq = {seq}")).await;
            (self.seq, self.state) = (seq, state);
            self.at += 1;
        }

        fn history(&self) -> History {
            History::new(&self.history.url, 0).unwrap()
        }

        /// Runs the loop to its end, which only a fault brings.
        async fn faulted(&self) {
            let ran = timeout(Duration::from_secs(60), run(self.plain.clone(), self.history())).await;
            ran.expect("no fault ended it");
        }

        /// The cursor that another server finds, once it has the lock.
        async fn cursor(&self) -> i64 {
            let (history, deadline) = (self.history(), Instant::now() + Duration::from_secs(60));
            loop {
                if let Some(projector) = history.projector().await.unwrap() {
                    return projector.cursor();
                }
                assert!(Instant::now() < deadline, "the lock never came free");
                sleep(Duration::from_millis(5)).await;
            }
        }

        /// Waits until history holds the journal up to its end; returns the runs that ended.
        async fn caught_up(&self) -> Vec<RunId> {
            let (history, deadline) = (self.history(), Instant::now() + Duration::from_secs(60));
            loop {
                // An error until the projector has made the tables.
                let answer = history.ended(&Wanted { most: 100, ..Wanted::default() }).await;
                if let Ok((reach, runs)) = &answer
                    && reach.seq == self.seq
                {
                    return runs.iter().map(|run| run.run).collect();
                }
                assert!(Instant::now() < deadline, "history does not get to seq {}: {answer:?}", self.seq);
                sleep(Duration::from_millis(20)).await;
            }
        }

        /// The first and last seq of every gap.
        async fn gaps(&self) -> Vec<(i64, i64)> {
            let history = PgPool::connect(&self.history.url).await.unwrap();
            let sql = "select from_seq, to_seq from history.gap order by 1";
            sqlx::query_as(sql).fetch_all(&history).await.unwrap()
        }

        /// Every row of history, and when the cursor was last written.
        async fn rows(&self) -> Vec<String> {
            let history = PgPool::connect(&self.history.url).await.unwrap();
            let sql = "select t::text from history.projected t union all select t::text from history.gap t
                       union all select t::text from history.flow_version t union all select t::text from history.run t
                       union all select t::text from history.task t union all select t::text from history.attempt t
                       order by 1";
            sqlx::query_scalar(sql).fetch_all(&history).await.unwrap()
        }

        async fn drop(self) {
            self.journal.drop().await;
            self.history.drop().await;
        }
    }

    #[tokio::test]
    async fn an_unknown_kind_stops_the_projector_at_the_fact_before_it() {
        let Some(mut kept) = Kept::new("unknown_kind").await else { return };
        kept.add(&kept.flow()).await;
        kept.add(&kept.run(1)[..3]).await;
        kept.write("from_the_future", b"{}").await;
        kept.faulted().await;
        assert_eq!(kept.cursor().await, 5, "the facts before it are history, and the lock is free for a newer server");
        kept.drop().await;
    }

    #[tokio::test]
    async fn a_projector_that_starts_late_records_the_gap_and_names_the_tasks() {
        let Some(mut kept) = Kept::new("late").await else { return };
        kept.add(&kept.flow()).await;
        for run in 1..=5 {
            kept.add(&kept.run(run)).await;
        }
        // The sixth run begins before the gap's end and ends after it.
        let sixth = kept.run(6);
        kept.add(&sixth[..3]).await;
        assert_eq!(kept.seq, 40);
        kept.plain.put_snapshot(40, &serde_json::to_vec(&kept.state).unwrap()).await.unwrap();
        kept.add(&sixth[3..]).await;
        kept.add(&kept.run(7)).await;
        kept.lose("seq <= 40").await;

        let running = tokio::spawn(run(kept.plain.clone(), kept.history()));
        assert_eq!(kept.caught_up().await, [7]);
        assert_eq!(kept.gaps().await, [(1, 40)]);
        let (_, past) = kept.history().past(7).await.unwrap();
        let past = past.unwrap();
        assert_eq!((past.run.tasks, past.run.tasks_done, past.tasks.len(), past.attempts.len()), (1, 1, 1, 1));
        let history = PgPool::connect(&kept.history.url).await.unwrap();
        let tasks: Vec<(i64, String)> =
            sqlx::query_as("select run, id from history.task").fetch_all(&history).await.unwrap();
        assert_eq!(tasks, [(7, "a".to_owned())]);
        // And it goes on from there.
        kept.add(&kept.run(8)).await;
        assert_eq!(kept.caught_up().await, [8, 7]);
        assert_eq!(kept.gaps().await, [(1, 40)]);
        running.abort();
        drop(running.await);
        kept.drop().await;
    }

    /// A flow goes back to a version whose last run left history long ago. The journal says only that it is current.
    #[tokio::test]
    async fn a_version_that_left_with_its_last_run_comes_back_with_the_next_one() {
        let Some(mut kept) = Kept::new("version_again").await else { return };
        kept.add(&kept.flow()).await;
        kept.add(&kept.run(1)).await;
        let mut newer = flow("f", &[task("a", json!({})), task("b", json!({}))], json!({})).ir().clone();
        newer.version = "2".into();
        kept.at += 1;
        let (at, newer) = (kept.at, Flow::new(newer).unwrap());
        kept.add(&[Fact::FlowRegistered { at, flow: newer }]).await;
        let running = tokio::spawn(run(kept.plain.clone(), kept.history()));
        let pool = PgPool::connect(&kept.history.url).await.unwrap();
        // From the journal's start the first time, and then from a snapshot and what is after it.
        for next in [2, 3] {
            assert_eq!(kept.caught_up().await, [next - 1]);
            sqlx::raw_sql("update history.run set ended_at_ms = 1").execute(&pool).await.unwrap();
            assert_eq!(kept.history().remove_old_runs(1, 10).await.unwrap().gone, 1);
            assert_eq!(kept.history().remove_unused_versions().await.unwrap(), 1);
            kept.add(&kept.run(next)).await;
            assert_eq!(kept.caught_up().await, [next]);
            assert_eq!(kept.history().past(next).await.unwrap().1.unwrap().version, "1");
            kept.plain.put_snapshot(kept.seq, &serde_json::to_vec(&kept.state).unwrap()).await.unwrap();
        }
        running.abort();
        drop(running.await);
        kept.drop().await;
    }

    #[tokio::test]
    async fn a_commit_is_heard_of_before_the_next_poll() {
        let Some(mut kept) = Kept::new("heard").await else { return };
        kept.add(&kept.flow()).await;
        let running = tokio::spawn(run(kept.plain.clone(), kept.history()));
        kept.caught_up().await;
        let start = Instant::now();
        for run in 1..=10 {
            kept.add(&kept.run(run)).await;
            kept.caught_up().await;
        }
        // Each would wait for a whole pause between two polls: 10 s in all.
        assert!(start.elapsed() < POLL * 5, "{:?}", start.elapsed());
        running.abort();
        drop(running.await);
        kept.drop().await;
    }

    /// Without the versions in a snapshot, later runs could not name their tasks.
    #[tokio::test]
    async fn a_gap_that_no_snapshot_covers_is_a_fault() {
        let Some(mut kept) = Kept::new("uncovered").await else { return };
        kept.add(&kept.flow()).await;
        kept.plain.put_snapshot(2, &serde_json::to_vec(&kept.state).unwrap()).await.unwrap();
        kept.add(&kept.run(1)).await;
        kept.lose("seq <= 5").await;
        kept.faulted().await;
        assert_eq!((kept.cursor().await, kept.gaps().await), (0, vec![]));
        kept.drop().await;
    }

    /// Old facts go from the journal's beginning. One missing after others that are there was lost.
    #[tokio::test]
    async fn a_hole_in_the_journal_is_a_fault_and_not_a_gap() {
        let Some(mut kept) = Kept::new("hole").await else { return };
        kept.add(&kept.flow()).await;
        kept.add(&kept.run(1)).await;
        kept.plain.put_snapshot(9, &serde_json::to_vec(&kept.state).unwrap()).await.unwrap();
        kept.lose("seq = 4").await;
        // The first time it is within a page, the second time right after the cursor.
        for _ in 0..2 {
            kept.faulted().await;
            assert_eq!((kept.cursor().await, kept.gaps().await), (3, vec![]));
        }
        kept.drop().await;
    }

    #[tokio::test]
    async fn a_journal_that_ends_before_the_cursor_is_not_projected() {
        let Some(mut kept) = Kept::new("set_back").await else { return };
        let facts = [&kept.flow()[..], &kept.run(1)].concat();
        kept.history().projector().await.unwrap().unwrap().apply(&facts).await.unwrap();
        assert_eq!(kept.cursor().await, 9);
        let rows = kept.rows().await;
        kept.add(&facts[..8]).await;
        kept.faulted().await;
        assert_eq!(kept.rows().await, rows);
        assert_eq!(kept.cursor().await, 9);
        kept.drop().await;
    }

    /// Longer than history again, the journal looks like one that went on. What tells is the fact at the cursor.
    #[tokio::test]
    async fn a_journal_that_was_set_back_and_grew_past_the_cursor_is_not_projected() {
        let Some(mut kept) = Kept::new("grown").await else { return };
        kept.add(&kept.flow()).await;
        let first = kept.run(1);
        kept.add(&first[..3]).await;
        let state = kept.state.clone();
        kept.add(&first[3..]).await;
        let running = tokio::spawn(run(kept.plain.clone(), kept.history()));
        assert_eq!(kept.caught_up().await, [1]);
        let rows = kept.rows().await;

        // It has the lock and goes on asking while the journal changes under it.
        kept.set_back(5, state).await;
        kept.add(&kept.run(1)[3..]).await;
        kept.add(&kept.run(2)).await;
        assert_eq!(kept.seq, 16);
        timeout(Duration::from_secs(60), running).await.expect("no fault ended it").unwrap();
        assert_eq!(kept.rows().await, rows);
        // Nor does a server that was started again go on.
        kept.faulted().await;
        assert_eq!(kept.rows().await, rows);
        assert_eq!(kept.cursor().await, 9);
        kept.drop().await;
    }

    /// The journal lets go of old facts, the one at the cursor too: that is no sign of another journal.
    #[tokio::test]
    async fn a_journal_that_let_go_of_all_that_history_read_goes_on() {
        let Some(mut kept) = Kept::new("let_go").await else { return };
        let facts = [&kept.flow()[..], &kept.run(1)].concat();
        kept.add(&facts).await;
        kept.history().projector().await.unwrap().unwrap().apply(&facts).await.unwrap();
        kept.lose("seq <= 9").await;
        kept.add(&kept.run(2)).await;
        let running = tokio::spawn(run(kept.plain.clone(), kept.history()));
        assert_eq!(kept.caught_up().await, [2, 1]);
        assert_eq!(kept.gaps().await, vec![]);
        running.abort();
        drop(running.await);
        kept.drop().await;
    }

    /// The process that reads a page also schedules, and must not hold as much as a thousand of the largest facts.
    #[tokio::test]
    async fn large_facts_are_read_a_few_at_a_time() {
        let Some(mut kept) = Kept::new("large").await else { return };
        for n in 0..5 {
            let name = format!("{n}{}", "x".repeat(MOST_BYTES * 2 / 5));
            kept.add(&[Fact::LimitSet { at: kept.at, name, capacity: 1 }]).await;
        }
        let mut projector = kept.history().projector().await.unwrap().unwrap();
        let mut cursors = vec![];
        while step(&kept.plain, &mut projector, &[]).await.unwrap() {
            cursors.push(projector.cursor());
        }
        assert_eq!(cursors, [2, 4, 5], "two of them fit the bound, and a third does not");
        drop(projector);
        kept.drop().await;
    }

    /// The fact that enabled the feature is in the gap, and an agent that was confirmed gone gives no reason.
    #[tokio::test]
    async fn after_a_gap_the_snapshot_tells_that_causes_are_told() {
        let Some(mut kept) = Kept::new("causes").await else { return };
        kept.add(&kept.flow()).await;
        kept.add(&[Fact::FeatureEnabled { at: kept.at, feature: Feature::FailureCause }]).await;
        kept.plain.put_snapshot(3, &serde_json::to_vec(&kept.state).unwrap()).await.unwrap();
        kept.lose("seq <= 3").await;
        let (at, run) = (kept.at, 1);
        kept.add(&kept.run(run)[..5]).await;
        let failed = Fact::TaskFailed { at, run, task: 0, cause: Cause::Infra, retry_at: None, reason: None };
        kept.add(&[failed, Fact::RunFinished { at, run, end: RunEnd::Failed }]).await;
        let running = tokio::spawn(super::run(kept.plain.clone(), kept.history()));
        assert_eq!(kept.caught_up().await, [run]);
        assert_eq!(kept.gaps().await, [(1, 3)]);
        let (_, past) = kept.history().past(run).await.unwrap();
        assert_eq!(past.unwrap().attempts[0].failed_by, Some(Blame::Platform));
        running.abort();
        drop(running.await);
        kept.drop().await;
    }

    /// A host that takes the connection and never says a word. Only the limit and the pause pass by the test's clock:
    /// connections take real time, of which a clock that jumps ahead leaves them none.
    #[tokio::test]
    async fn a_history_database_that_never_answers_is_asked_again() {
        let Some(scratch) = Scratch::new("mute").await else { return };
        let plain = scratch.store().await;
        let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("postgres://nobody@{}/none", silent.local_addr().unwrap());
        let running = tokio::spawn(run(plain, History::new(&address, 0).unwrap()));
        let real = Duration::from_secs(30);
        // Open to the end, so that nothing but the limit ends the first try.
        let _first = timeout(real, silent.accept()).await.expect("it never asked").unwrap();
        tokio::time::pause();
        for pause in [LONGEST, AGAIN] {
            tokio::time::advance(pause + Duration::from_millis(1)).await;
            tokio::task::yield_now().await; // the loop gets to what it waits for next
        }
        tokio::time::resume();
        timeout(real, silent.accept()).await.expect("the first try never ended").unwrap();
        running.abort();
        drop(running.await);
        scratch.drop().await;
    }
}
