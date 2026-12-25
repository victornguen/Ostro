//! Run history against a real Postgres. Needs `TEST_DATABASE_URL`, and says so when it is missing.
//!
//! What history must hold is told by the core's own fold: every journal here folds, so none tells of what the core
//! never writes, and what is not foldable cannot be asserted by mistake.
#![allow(clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::task::Poll;
use std::time::{Duration, Instant};

use ostro_core::fact::{Cause, Fact, Feature, RunEnd, SkipReason, Token, Trigger};
use ostro_core::ir::Flow;
use ostro_core::model::{Ms, RunId};
use ostro_core::state::{Run, State, TaskState};
use ostro_store::{History, NewFact, Projector, Store, StoreError};
use serde_json::{Value as Json, json};
use sqlx::PgPool;

/// A database of its own for each test, named apart from the other suites'. A test that fails leaves it to be looked
/// at; the next run of the test drops it.
struct Scratch {
    admin: PgPool,
    name: String,
    url: String,
    pool: PgPool,
}

impl Scratch {
    async fn new(name: &str) -> Option<Self> {
        let Ok(admin_url) = std::env::var("TEST_DATABASE_URL") else {
            // In CI a skipped suite would show as a pass.
            assert!(
                std::env::var_os("CI").is_none(),
                "SKIPPED: TEST_DATABASE_URL is not set (and CI is set, so the suite fails)"
            );
            eprintln!("SKIPPED: TEST_DATABASE_URL is not set");
            return None;
        };
        let name = format!("ostro_test_history_{name}");
        let admin = PgPool::connect(&admin_url).await.unwrap();
        for sql in [format!("drop database if exists {name} with (force)"), format!("create database {name}")] {
            sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&admin).await.unwrap();
        }
        let url = format!("{}/{name}", admin_url.rsplit_once('/').unwrap().0);
        let pool = PgPool::connect(&url).await.unwrap();
        Some(Self { admin, name, url, pool })
    }

    async fn drop(self) {
        let sql = format!("drop database {} with (force)", self.name);
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&self.admin).await.unwrap();
    }

    /// The right to write, as soon as the session that had it is gone.
    async fn projector(&self, shard: i16) -> Projector {
        let history = History::new(&self.url, shard).unwrap();
        let since = Instant::now();
        loop {
            if let Some(projector) = history.projector().await.unwrap() {
                return projector;
            }
            // Postgres frees it once it sees the closed connection: milliseconds, but its process has to get a turn on
            // a machine that is busy with other suites. The bound only has to be shorter than for ever.
            assert!(since.elapsed() < Duration::from_secs(60), "the lock never came free");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Every row of the shard in every table, but not when it was written.
    async fn dump(&self, shard: i16) -> Vec<String> {
        let sql = "select 'projected ' || (to_jsonb(t) - '{shard,moved_at}'::text[])::text from history.projected t
                   where shard = $1
                   union all select 'gap ' || (to_jsonb(t) - '{shard,seen_at}'::text[])::text from history.gap t
                   where shard = $1
                   union all select 'flow_version ' || (to_jsonb(t) - 'shard')::text from history.flow_version t
                   where shard = $1
                   union all select 'run ' || (to_jsonb(t) - 'shard')::text from history.run t where shard = $1
                   union all select 'task ' || (to_jsonb(t) - 'shard')::text from history.task t where shard = $1
                   union all select 'attempt ' || (to_jsonb(t) - 'shard')::text from history.attempt t where shard = $1
                   order by 1";
        sqlx::query_scalar(sql).bind(shard).fetch_all(&self.pool).await.unwrap()
    }

    /// Shard 0's attempts, by run, position and number.
    async fn attempts(&self) -> Vec<Attempt> {
        let sql = "select run, position, number, agent, assigned_at_ms, started_at_ms, ended_at_ms, outcome, failed_by,
                          reason
                   from history.attempt where shard = 0 order by run, position, number";
        sqlx::query_as(sql).fetch_all(&self.pool).await.unwrap()
    }

    /// Shard 0's tasks that have a row, by run and position.
    async fn tasks(&self) -> Vec<(i64, i32, String)> {
        let sql = "select run, position, id from history.task where shard = 0 order by run, position";
        sqlx::query_as(sql).fetch_all(&self.pool).await.unwrap()
    }

    /// Shard 0's runs, with their tasks and how many of those are done.
    async fn runs(&self) -> Vec<(i64, String, i64, i64)> {
        let sql = "select run, state, tasks, tasks_done from history.run where shard = 0 order by run";
        sqlx::query_as(sql).fetch_all(&self.pool).await.unwrap()
    }
}

/// Run, position, number, agent; assigned, started and ended; outcome, who failed it, and the reason.
type Attempt = (i64, i32, i64, String, i64, Option<i64>, Option<i64>, Option<String>, Option<String>, Option<String>);

fn attempt(
    (run, position, number): (i64, i32, i64),
    (assigned, started, ended): (i64, Option<i64>, i64),
    (outcome, by, reason): (&str, Option<&str>, Option<&str>),
) -> Attempt {
    let own = |text: Option<&str>| text.map(str::to_owned);
    // As the script names them.
    let agent = format!("agent-{number}");
    (run, position, number, agent, assigned, started, Some(ended), own(Some(outcome)), own(by), own(reason))
}

/// Flow `f` with tasks of these ids.
fn flow(version: &str, tasks: &[&str]) -> Flow {
    let task = |id: &&str| {
        json!({"id": id, "kind": "python", "entrypoint": "pkg.mod:t", "code_hash": "h", "inputs": [], "after": [],
               "outputs": [], "retry": {"max_attempts": 9, "delay_ms": 0, "backoff": 1.0, "max_delay_ms": 0},
               "timeout_ms": null, "lease_ms": 1000, "limits": [], "resources": {}, "mode": "warm"})
    };
    let tasks: Vec<Json> = tasks.iter().map(task).collect();
    let ir = json!({"format": 2, "id": "f", "namespace": "n", "version": version, "image": "i", "pool": "p",
                    "params": {}, "schedule": null, "catch_up": "none", "max_active_runs": 9, "max_active_tasks": 9,
                    "tasks": tasks});
    serde_json::from_value(ir).unwrap()
}

/// A journal written by hand. Fact `seq` has the time `10 * seq`, and must fold.
#[derive(Default)]
struct Script {
    state: State,
    facts: Vec<Fact>,
}

impl Script {
    fn add(&mut self, fact: impl FnOnce(Ms) -> Fact) -> &mut Self {
        let fact = fact(10 * (self.facts.len() as Ms + 1));
        self.state.fold(&fact).unwrap();
        self.facts.push(fact);
        self
    }

    fn enabled(&mut self, feature: Feature) -> &mut Self {
        self.add(|at| Fact::FeatureEnabled { at, feature })
    }

    fn registered(&mut self, flow: Flow) -> &mut Self {
        self.add(|at| Fact::FlowRegistered { at, flow })
    }

    fn created(&mut self, run: RunId, version: &str) -> &mut Self {
        self.add(|at| Fact::RunCreated {
            at,
            run,
            flow: "f".into(),
            version: version.into(),
            key: format!("k{run}"),
            partition: None,
            generation: 1,
            params: json!({"x": "a\0b"}),
            trigger: Trigger::Manual,
        })
    }

    fn started(&mut self, run: RunId) -> &mut Self {
        self.add(|at| Fact::RunStarted { at, run })
    }

    fn ready(&mut self, run: RunId, task: u16) -> &mut Self {
        self.add(|at| Fact::TaskReady { at, run, task })
    }

    fn assigned(&mut self, run: RunId, task: u16, attempt: u32) -> &mut Self {
        let token = Token { run, task, attempt, nonce: 7 };
        self.add(|at| Fact::TaskAssigned { at, token, agent: format!("agent-{attempt}") })
    }

    /// Ready, assigned and running.
    fn begun(&mut self, run: RunId, task: u16, attempt: u32) -> &mut Self {
        self.ready(run, task).assigned(run, task, attempt).add(|at| Fact::TaskRunning { at, run, task })
    }

    fn abandoned(&mut self, run: RunId, task: u16) -> &mut Self {
        self.add(|at| Fact::AssignmentAbandoned { at, run, task })
    }

    fn succeeded(&mut self, run: RunId, task: u16, attempt: u32) -> &mut Self {
        let token = Token { run, task, attempt, nonce: 7 };
        self.add(|at| Fact::TaskSucceeded { at, token, outputs: Vec::new() })
    }

    fn failed(&mut self, run: RunId, task: u16, cause: Cause, retry: bool, reason: Option<&str>) -> &mut Self {
        let reason = reason.map(str::to_owned);
        self.add(|at| Fact::TaskFailed { at, run, task, cause, retry_at: retry.then_some(at), reason })
    }

    fn suspected(&mut self, run: RunId, task: u16, retry: bool) -> &mut Self {
        self.add(|at| Fact::AttemptSuspected { at, run, task, retry_at: retry.then_some(at) })
    }

    fn skipped(&mut self, run: RunId, task: u16, reason: SkipReason) -> &mut Self {
        self.add(|at| Fact::TaskSkipped { at, run, task, reason })
    }

    fn run_cancelling(&mut self, run: RunId) -> &mut Self {
        self.add(|at| Fact::RunCancelling { at, run })
    }

    fn cancelling(&mut self, run: RunId, task: u16) -> &mut Self {
        self.add(|at| Fact::TaskCancelling { at, run, task })
    }

    fn cancelled(&mut self, run: RunId, task: u16) -> &mut Self {
        self.add(|at| Fact::TaskCancelled { at, run, task })
    }

    fn finished(&mut self, run: RunId, end: RunEnd) -> &mut Self {
        self.add(|at| Fact::RunFinished { at, run, end })
    }
}

/// Everything that can become of a task and its attempts, in few facts.
fn scripted() -> Vec<Fact> {
    let mut script = Script::default();
    script.enabled(Feature::AttemptTimes).registered(flow("1", &["a", "b", "c"])).registered(flow("0", &[]));
    script.created(1, "1").started(1);
    script.begun(1, 0, 1).failed(1, 0, Cause::User, true, None);
    script.enabled(Feature::FailureCause);
    script.begun(1, 0, 2).failed(1, 0, Cause::Infra, true, Some("no memory"));
    script.begun(1, 0, 3).suspected(1, 0, true).ready(1, 0).succeeded(1, 0, 3);
    script.ready(1, 1).assigned(1, 1, 1).abandoned(1, 1).assigned(1, 1, 2);
    script.add(|at| Fact::TaskRunning { at, run: 1, task: 1 }).failed(1, 1, Cause::User, false, Some("broken"));
    script.skipped(1, 2, SkipReason::UpstreamFailed).finished(1, RunEnd::Failed);
    // One task is cancelled before it was ever ready, one while it runs, and one lost its last attempt.
    script.created(2, "1").started(2).begun(2, 0, 1).begun(2, 1, 1).suspected(2, 1, false);
    script.run_cancelling(2).cancelling(2, 0).cancelled(2, 2).cancelled(2, 0).finished(2, RunEnd::Cancelled);
    script.created(3, "1").run_cancelling(3).finished(3, RunEnd::Cancelled);
    script.created(4, "0").started(4).finished(4, RunEnd::Succeeded);
    script.created(5, "1").started(5).begun(5, 0, 1).succeeded(5, 0, 1).skipped(5, 1, SkipReason::NotTaken);
    // Abandoned, then cancelled while it waits for another agent.
    script.ready(5, 2).assigned(5, 2, 1).abandoned(5, 2).run_cancelling(5).cancelled(5, 2);
    script.finished(5, RunEnd::Cancelled);
    script.facts
}

/// What a server's state held of each run just before it ended, and what of interest happened on the way.
fn folded(facts: &[Fact], seen: &mut BTreeSet<&'static str>) -> BTreeMap<RunId, (RunEnd, Ms, Run)> {
    let (mut state, mut ended) = (State::default(), BTreeMap::new());
    for fact in facts {
        match fact {
            Fact::RunFinished { run, end, at } => {
                ended.insert(*run, (*end, *at, state.run(*run).unwrap().clone()));
            }
            Fact::TaskAssigned { token, .. } => {
                let task = state.task(token.run, token.task).unwrap();
                if task.user_failures + task.infra_failures > 0 {
                    seen.insert("retry");
                }
            }
            Fact::AttemptSuspected { .. } => _ = seen.insert("suspected"),
            Fact::TaskSucceeded { token, .. }
                if state.task(token.run, token.task).unwrap().state != TaskState::Running =>
            {
                seen.insert("late success");
            }
            Fact::AssignmentAbandoned { .. } => _ = seen.insert("abandoned"),
            Fact::TaskCancelled { .. } => _ = seen.insert("cancel"),
            Fact::TaskSkipped { .. } => _ = seen.insert("skip"),
            _ => {}
        }
        state.fold(fact).unwrap();
    }
    assert!(state.runs().is_empty(), "every run of these journals ends");
    ended
}

async fn project(projector: &mut Projector, facts: &[Fact], batch: usize) {
    for facts in facts.chunks(batch) {
        projector.apply(facts).await.unwrap();
    }
}

#[derive(sqlx::FromRow)]
struct TaskRow {
    position: i32,
    state: String,
    attempts: i64,
    user_failures: i64,
    infra_failures: i64,
    ready_at_ms: Option<i64>,
    ended_at_ms: Option<i64>,
    assigned: Option<i64>,
    started: Option<i64>,
}

/// The shard's history holds exactly these runs, each as the server had it.
async fn assert_as_folded(scratch: &Scratch, shard: i16, ended: &BTreeMap<RunId, (RunEnd, Ms, Run)>) {
    let sql = "select run from history.run where shard = $1 order by run";
    let held: Vec<i64> = sqlx::query_scalar(sql).bind(shard).fetch_all(&scratch.pool).await.unwrap();
    assert_eq!(held, ended.keys().copied().collect::<Vec<_>>(), "shard {shard}");
    for (id, (end, at, run)) in ended {
        let what = format!("shard {shard}, run {id}");
        let sql = "select flow, version, key, partition, generation, trigger, params_json, state
                   from history.run where shard = $1 and run = $2";
        type Text = (String, String, String, Option<String>, i32, String, String, String);
        let row: Text = sqlx::query_as(sql).bind(shard).bind(id).fetch_one(&scratch.pool).await.unwrap();
        let expected = (
            run.flow.clone(),
            run.version.clone(),
            run.key.clone(),
            run.partition.clone(),
            run.generation as i32,
            json!(run.trigger).as_str().unwrap().to_owned(),
            run.params.to_string(),
            json!(end).as_str().unwrap().to_owned(),
        );
        assert_eq!(row, expected, "{what}");
        let sql = "select created_at_ms, started_at_ms, ended_at_ms, tasks_done
                   from history.run where shard = $1 and run = $2";
        let row: (i64, Option<i64>, Option<i64>, i64) =
            sqlx::query_as(sql).bind(shard).bind(id).fetch_one(&scratch.pool).await.unwrap();
        let done = run.tasks.iter().filter(|task| task.state.is_final()).count() as i64;
        assert_eq!(row, (run.created_at, run.started_at, Some(*at), done), "{what}");

        let sql = "select t.position, t.state, t.attempts, t.user_failures, t.infra_failures, t.ready_at_ms,
                          t.ended_at_ms, a.assigned_at_ms as assigned, a.started_at_ms as started
                   from history.task t
                   left join history.attempt a on (a.shard, a.run, a.position, a.number)
                                                = (t.shard, t.run, t.position, t.attempts)
                   where t.shard = $1 and t.run = $2 order by t.position";
        let rows: Vec<TaskRow> = sqlx::query_as(sql).bind(shard).bind(id).fetch_all(&scratch.pool).await.unwrap();
        assert_eq!(rows.len(), run.tasks.len(), "{what}: every task ended, so each has a row");
        for (n, (row, task)) in rows.iter().zip(&run.tasks).enumerate() {
            let what = format!("{what}, task {n}");
            assert_eq!(row.position, n as i32, "{what}");
            assert_eq!(row.state, json!(task.state).as_str().unwrap(), "{what}");
            let counts = (row.attempts, row.user_failures, row.infra_failures);
            let expected = (task.attempts.into(), task.user_failures.into(), task.infra_failures.into());
            assert_eq!((counts, row.ready_at_ms), (expected, task.ready_at), "{what}");
            // The state has these times only from `attempt-times` on, and history has them always.
            for (of, held, known) in [
                ("ended", row.ended_at_ms, task.ended_at),
                ("assigned", row.assigned, task.assigned_at),
                ("started", row.started, task.started_at),
            ] {
                assert!(known.is_none() || held == known, "{what}: {of} at {held:?}, not {known:?}");
            }
            assert!(row.ended_at_ms.is_some(), "{what}");
        }
        // Each attempt has its row, and none is left under way.
        let sql = "select count(*), count(outcome), count(ended_at_ms)
                   from history.attempt where shard = $1 and run = $2";
        let counts: (i64, i64, i64) = sqlx::query_as(sql).bind(shard).bind(id).fetch_one(&scratch.pool).await.unwrap();
        let all = run.tasks.iter().map(|task| i64::from(task.attempts)).sum();
        assert_eq!(counts, (all, all, all), "{what}");
    }
}

/// A seed whose journal holds a late success: about one in ninety does, and none of the first hundred.
const LATE_SUCCESS: u64 = 207;

#[tokio::test]
async fn every_ended_run_is_as_a_server_folded_it() {
    let Some(scratch) = Scratch::new("oracle").await else { return };
    let mut seen = BTreeSet::new();
    // A shard for each seed.
    for seed in (0..40).chain([LATE_SUCCESS]) {
        let facts = ostro_sim::journal(seed);
        let ended = folded(&facts, &mut seen);
        let shard = seed as i16;
        project(&mut scratch.projector(shard).await, &facts, 500).await;
        assert_as_folded(&scratch, shard, &ended).await;
    }
    let all = ["abandoned", "cancel", "late success", "retry", "skip", "suspected"];
    assert_eq!(seen.iter().copied().collect::<Vec<_>>(), all, "the seeds no longer cover everything");

    let (facts, mut seen) = (scripted(), BTreeSet::new());
    let ended = folded(&facts, &mut seen);
    project(&mut scratch.projector(1000).await, &facts, 500).await;
    assert_as_folded(&scratch, 1000, &ended).await;
    assert_eq!(seen.iter().copied().collect::<Vec<_>>(), all, "nor does the script");
    scratch.drop().await;
}

/// After every fact, not only at the end: the rows of a run under way follow the fold as well.
#[tokio::test]
async fn a_run_under_way_is_as_a_server_has_it() {
    let Some(scratch) = Scratch::new("under_way").await else { return };
    let mut projector = scratch.projector(0).await;
    let mut state = State::default();
    for fact in scripted() {
        state.fold(&fact).unwrap();
        projector.apply(std::slice::from_ref(&fact)).await.unwrap();
        let sql = "select run, state, tasks_done from history.run where ended_at_ms is null order by run";
        let runs: Vec<(i64, String, i64)> = sqlx::query_as(sql).fetch_all(&scratch.pool).await.unwrap();
        let word = |value: Json| value.as_str().unwrap().to_owned();
        let live = state.runs().iter().map(|(id, run)| {
            (*id, word(json!(run.state)), run.tasks.iter().filter(|task| task.state.is_final()).count() as i64)
        });
        assert_eq!(runs, live.collect::<Vec<_>>(), "after {fact:?}");
        let sql = "select t.run, t.position, t.state, t.attempts, t.ready_at_ms, t.ended_at_ms
                   from history.task t join history.run r using (shard, run)
                   where r.ended_at_ms is null order by run, position";
        type Row = (i64, i32, String, i64, Option<i64>, Option<i64>);
        let tasks: Vec<Row> = sqlx::query_as(sql).fetch_all(&scratch.pool).await.unwrap();
        let live = state.runs().iter().flat_map(|(id, run)| run.tasks.iter().enumerate().map(move |at| (*id, at)));
        let live = live.filter(|(_, (_, task))| task.state != TaskState::Pending).map(|(run, (n, task))| {
            (run, n as i32, word(json!(task.state)), task.attempts.into(), task.ready_at, task.ended_at)
        });
        assert_eq!(tasks, live.collect::<Vec<_>>(), "after {fact:?}");
    }
    scratch.drop().await;
}

#[tokio::test]
async fn the_same_rows_whatever_the_batches() {
    let Some(scratch) = Scratch::new("batches").await else { return };
    let mut journals: Vec<_> = [0, 1, 2, LATE_SUCCESS].map(ostro_sim::journal).into();
    journals.push(scripted());
    let mut shard = 0;
    for (n, facts) in journals.iter().enumerate() {
        let mut dumps = Vec::new();
        for batch in [1, 7, 1000] {
            project(&mut scratch.projector(shard).await, facts, batch).await;
            dumps.push(scratch.dump(shard).await);
            shard += 1;
        }
        for facts in facts.chunks(7) {
            scratch.projector(shard).await.apply(facts).await.unwrap();
        }
        dumps.push(scratch.dump(shard).await);
        shard += 1;
        assert!(dumps[0].len() > 10, "journal {n} left nothing");
        assert!(dumps.iter().all(|dump| dump == &dumps[0]), "journal {n}");
    }
    scratch.drop().await;
}

#[tokio::test]
async fn what_is_left_of_each_kind_of_attempt() {
    let Some(scratch) = Scratch::new("attempts").await else { return };
    let mut script = Script::default();
    script.enabled(Feature::FailureCause).registered(flow("1", &["a", "b", "c", "d"]));
    script.created(1, "1").started(1); // 3 and 4
    // Lost, then a late success: 5 to 10.
    script.begun(1, 0, 1).suspected(1, 0, true).ready(1, 0).succeeded(1, 0, 1);
    // Abandoned, and its number is used up: 11 to 14.
    script.ready(1, 1).assigned(1, 1, 1).abandoned(1, 1).assigned(1, 1, 2);
    // Failed: 15 to 18.
    script.begun(1, 2, 1).failed(1, 2, Cause::User, true, Some("broken"));
    script.run_cancelling(1); // 19
    // One is assigned, one waits for a retry, one was never ready: 20 to 24.
    script.cancelling(1, 1).cancelled(1, 1).cancelled(1, 2).cancelled(1, 3).finished(1, RunEnd::Cancelled);
    script.created(2, "1").run_cancelling(2).finished(2, RunEnd::Cancelled);
    project(&mut scratch.projector(0).await, &script.facts, 1000).await;

    let left = [
        attempt((1, 0, 1), (60, Some(70), 100), ("succeeded", None, None)),
        attempt((1, 1, 1), (120, None, 130), ("abandoned", None, None)),
        attempt((1, 1, 2), (140, None, 210), ("cancelled", None, None)),
        attempt((1, 2, 1), (160, Some(170), 180), ("failed", Some("task"), Some("broken"))),
    ];
    assert_eq!(scratch.attempts().await, left);
    let sql = "select infra_failures from history.task where run = 1 and position = 0";
    assert_eq!(sqlx::query_scalar::<_, i64>(sql).fetch_one(&scratch.pool).await.unwrap(), 1, "it was lost once");
    let cancelled = || "cancelled".to_owned();
    assert_eq!(scratch.runs().await, [(1, cancelled(), 4, 4), (2, cancelled(), 4, 0)]);
    let ids = [(1, 0, "a".into()), (1, 1, "b".into()), (1, 2, "c".into()), (1, 3, "d".into())];
    assert_eq!(scratch.tasks().await, ids, "a run cancelled while queued has no tasks");
    let sql = "select started_at_ms from history.run where run = 2";
    assert_eq!(sqlx::query_scalar::<_, Option<i64>>(sql).fetch_one(&scratch.pool).await.unwrap(), None);
    scratch.drop().await;
}

/// Who failed each attempt of run 1's first task, in order.
async fn blamed(scratch: &Scratch) -> Vec<Option<String>> {
    scratch.attempts().await.into_iter().filter(|row| (row.0, row.1) == (1, 0)).map(|row| row.8).collect()
}

#[tokio::test]
async fn causes_are_told_only_once_the_journal_tells_them() {
    let mut script = Script::default();
    script.registered(flow("1", &["a"])).created(1, "1").started(1);
    script.begun(1, 0, 1).failed(1, 0, Cause::User, true, None);
    script.begun(1, 0, 2).failed(1, 0, Cause::Infra, true, None);
    script.begun(1, 0, 3).suspected(1, 0, true);
    script.enabled(Feature::AttemptTimes); // which says nothing of causes
    script.begun(1, 0, 4).failed(1, 0, Cause::User, true, None);
    script.enabled(Feature::FailureCause);
    script.begun(1, 0, 5).failed(1, 0, Cause::User, true, None);
    script.begun(1, 0, 6).failed(1, 0, Cause::Infra, true, Some("no memory"));
    script.begun(1, 0, 7).suspected(1, 0, false).finished(1, RunEnd::Failed);
    let by = [None, None, Some("lost"), None, Some("task"), Some("platform"), Some("lost")];
    // In one batch a failure's place in it decides; one by one, what the batches before it left behind.
    for (name, batch) in [("causes_at_once", 1000), ("causes_one_by_one", 1)] {
        let Some(scratch) = Scratch::new(name).await else { return };
        project(&mut scratch.projector(0).await, &script.facts, batch).await;
        assert_eq!(blamed(&scratch).await, by.map(|by| by.map(str::to_owned)), "{name}");
        scratch.drop().await;
    }
}

#[tokio::test]
async fn after_a_gap_only_whole_runs_are_held() {
    let Some(scratch) = Scratch::new("gap").await else { return };
    let mut script = Script::default();
    script.registered(flow("1", &["a", "b"]));
    script.created(1, "1").started(1).begun(1, 0, 1).succeeded(1, 0, 1).skipped(1, 1, SkipReason::NotTaken);
    script.finished(1, RunEnd::Succeeded);
    script.created(2, "1").started(2).begun(2, 0, 1);
    let kept = script.facts.len();
    let mut projector = scratch.projector(0).await;
    projector.apply(&script.facts).await.unwrap();

    // Another shard is in the middle of the same journal, and has no gap.
    scratch.projector(1).await.apply(&script.facts).await.unwrap();
    let other = scratch.dump(1).await;
    assert!(other.iter().any(|row| row.contains("running")), "{other:?}");

    // Gone before they were read: a version, and the start of a run.
    script.registered(flow("2", &["c"])).created(3, "2").started(3).begun(3, 0, 1);
    while script.facts.len() < 49 {
        script.add(|at| Fact::LimitSet { at, name: "l".into(), capacity: 1 });
    }
    // From 50 on: what is left of both runs, a whole one, and a version that the snapshot knew already.
    script.succeeded(3, 0, 1).finished(3, RunEnd::Succeeded);
    script.succeeded(2, 0, 1).begun(2, 1, 1).succeeded(2, 1, 1).finished(2, RunEnd::Succeeded);
    script.created(4, "2").started(4).begun(4, 0, 1).succeeded(4, 0, 1).finished(4, RunEnd::Succeeded);
    let before_third = script.facts.len();
    script.registered(flow("3", &[]));
    let known = [flow("1", &["a", "b"]), flow("2", &["c"]), flow("3", &[])];
    projector.skip_to(50, script.facts[49].at(), &known.each_ref()).await.unwrap();
    assert_eq!(projector.cursor(), 49);

    let versions = async || -> Vec<(String, Option<i64>, Vec<String>)> {
        let sql = "select version, registered_at_ms, task_ids from history.flow_version where shard = 0
                   order by version";
        sqlx::query_as(sql).fetch_all(&scratch.pool).await.unwrap()
    };
    let one = ("1".to_owned(), Some(10), vec!["a".to_owned(), "b".to_owned()]);
    let two = ("2".to_owned(), None, vec!["c".to_owned()]);
    projector.apply(&script.facts[49..before_third]).await.unwrap();
    assert_eq!(versions().await, [one.clone(), two.clone(), ("3".to_owned(), None, vec![])]);
    projector.apply(&script.facts[before_third..]).await.unwrap();
    let registered = script.facts[before_third].at();
    assert_eq!(versions().await, [one, two, ("3".to_owned(), Some(registered), vec![])]);

    let succeeded = || "succeeded".to_owned();
    assert_eq!(scratch.runs().await, [(1, succeeded(), 2, 2), (4, succeeded(), 1, 1)]);
    assert_eq!(scratch.tasks().await, [(1, 0, "a".into()), (1, 1, "b".into()), (4, 0, "c".into())]);
    let runs: Vec<i64> = scratch.attempts().await.iter().map(|row| row.0).collect();
    assert_eq!(runs, [1, 4]);
    let gaps: Vec<(i64, i64, Option<i64>, i64)> =
        sqlx::query_as("select from_seq, to_seq, from_ms, to_ms from history.gap where shard = 0")
            .fetch_all(&scratch.pool)
            .await
            .unwrap();
    assert_eq!(scratch.dump(1).await, other, "the gap is one shard's own");
    assert_eq!(gaps, [(kept as i64 + 1, 49, Some(10 * kept as i64), 500)]);
    scratch.drop().await;
}

#[tokio::test]
async fn after_a_gap_a_reason_shows_that_causes_are_told() {
    let Some(scratch) = Scratch::new("reason").await else { return };
    let mut script = Script::default();
    script.enabled(Feature::FailureCause).registered(flow("1", &["a"]));
    let gone = script.facts.len();
    script.created(1, "1").started(1);
    script.begun(1, 0, 1).failed(1, 0, Cause::Infra, true, None);
    script.begun(1, 0, 2).failed(1, 0, Cause::Infra, true, Some("no memory"));
    script.begun(1, 0, 3).failed(1, 0, Cause::User, false, None).finished(1, RunEnd::Failed);
    let mut projector = scratch.projector(0).await;
    projector.skip_to(gone as i64 + 1, script.facts[gone].at(), &[&flow("1", &["a"])]).await.unwrap();
    projector.apply(&script.facts[gone..]).await.unwrap();
    assert_eq!(blamed(&scratch).await, [None, Some("platform".to_owned()), Some("task".to_owned())]);
    let from: Option<i64> =
        sqlx::query_scalar("select from_ms from history.gap").fetch_one(&scratch.pool).await.unwrap();
    assert_eq!(from, None, "history held nothing before it");
    scratch.drop().await;
}

/// Postgres refuses one in a text column: unhandled, it would stop the projector for good.
#[tokio::test]
async fn a_zero_character_in_a_reason_is_replaced() {
    let Some(scratch) = Scratch::new("zero").await else { return };
    let mut script = Script::default();
    script.enabled(Feature::FailureCause).registered(flow("1", &["a\0"])).created(1, "1").started(1);
    script.begun(1, 0, 1).failed(1, 0, Cause::User, false, Some("b\0c")).finished(1, RunEnd::Failed);
    let mut projector = scratch.projector(0).await;
    projector.apply(&script.facts).await.unwrap();
    assert_eq!(projector.cursor(), script.facts.len() as i64);
    assert_eq!(scratch.attempts().await[0].9.as_deref(), Some("b\u{fffd}c"));
    assert_eq!(scratch.tasks().await, [(1, 0, "a\u{fffd}".into())]);
    // What is kept as JSON is as it was.
    let sql = "select v.graph_json, r.params_json from history.flow_version v, history.run r";
    let (graph, params): (String, String) = sqlx::query_as(sql).fetch_one(&scratch.pool).await.unwrap();
    assert_eq!(serde_json::from_str::<Flow>(&graph).unwrap(), flow("1", &["a\0"]));
    assert_eq!(serde_json::from_str::<Json>(&params).unwrap(), json!({"x": "a\0b"}));
    scratch.drop().await;
}

#[tokio::test]
async fn a_batch_after_the_cursor_moved_writes_nothing() {
    let Some(scratch) = Scratch::new("moved").await else { return };
    let facts = scripted();
    let mut projector = scratch.projector(0).await;
    projector.apply(&facts[..10]).await.unwrap();
    sqlx::raw_sql("update history.projected set seq = seq + 1").execute(&scratch.pool).await.unwrap();
    let before = scratch.dump(0).await;
    let moved = projector.apply(&facts[10..]).await;
    assert!(matches!(moved, Err(StoreError::Moved(10))), "{moved:?}");
    let moved = projector.skip_to(50, 500, &[&flow("9", &[])]).await;
    assert!(matches!(moved, Err(StoreError::Moved(10))), "{moved:?}");
    assert_eq!(projector.cursor(), 10);
    assert_eq!(scratch.dump(0).await, before);
    scratch.drop().await;
}

/// `None` when the work was not done after this many polls, and it is dropped there, as at a stop of the server.
/// Counted in polls and not in time: a batch waits for the database about ten times on a machine of any speed.
async fn cut_after<T>(mut polls: u64, work: impl Future<Output = T>) -> Option<T> {
    let mut work = std::pin::pin!(work);
    std::future::poll_fn(|context| match work.as_mut().poll(context) {
        Poll::Ready(done) => Poll::Ready(Some(done)),
        Poll::Pending if polls <= 1 => Poll::Ready(None),
        Poll::Pending => {
            polls -= 1;
            Poll::Pending
        }
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn one_projector_at_a_time() {
    let Some(scratch) = Scratch::new("lock").await else { return };
    let facts = ostro_sim::journal(LATE_SUCCESS);
    let history = History::new(&scratch.url, 0).unwrap();
    let mut first = history.projector().await.unwrap().unwrap();
    assert!(history.projector().await.unwrap().is_none(), "the first has the lock");
    let other = History::new(&scratch.url, 1).unwrap().projector().await.unwrap();
    assert!(other.is_some(), "another shard's is another lock");
    first.apply(&facts[..5]).await.unwrap();
    drop(first);
    assert_eq!(scratch.projector(0).await.cursor(), 5);

    // Three nodes over one journal. Each stops at a random moment, also in the middle of a batch. Three batches of
    // four are let finish however long they take, so the journal gets on at any speed of the machine.
    project(&mut scratch.projector(2).await, &facts, 1000).await;
    let whole = scratch.dump(2).await;
    let facts = std::sync::Arc::new(facts);
    let nodes = (0..3u64).map(|node| {
        let (history, facts) = (History::new(&scratch.url, 3).unwrap(), facts.clone());
        tokio::spawn(async move {
            let mut seed = node + 1;
            let mut random = move |below: u64| {
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                (seed >> 33) % below
            };
            let (mut terms, mut cut) = (0, 0);
            loop {
                let Some(mut projector) = history.projector().await.unwrap() else {
                    tokio::time::sleep(Duration::from_millis(random(5))).await;
                    continue;
                };
                terms += 1;
                for _ in 0..random(5) {
                    let left = &facts[projector.cursor() as usize..];
                    if left.is_empty() {
                        return (terms, cut);
                    }
                    let batch = &left[..left.len().min(1 + random(10) as usize)];
                    if random(4) > 0 {
                        projector.apply(batch).await.unwrap();
                    } else if let Some(applied) = cut_after(1 + random(12), projector.apply(batch)).await {
                        applied.unwrap();
                    } else {
                        cut += 1;
                        break;
                    }
                }
            }
        })
    });
    let nodes: Vec<_> = nodes.collect();
    let (mut terms, mut cut) = (Vec::new(), 0);
    for node in nodes {
        // Seconds on a free machine. Only so that a hang ends; a machine many times slower still meets it.
        let (had, stopped): (u32, u32) = tokio::time::timeout(Duration::from_secs(600), node).await.unwrap().unwrap();
        terms.push(had);
        cut += stopped;
    }
    println!("terms of the three nodes: {terms:?}, {cut} batches cut short");
    assert!(terms.iter().sum::<u32>() > 10 && cut > 0, "they hardly competed: {terms:?}, {cut} batches cut short");
    assert_eq!(scratch.dump(3).await, whole);
    scratch.drop().await;
}

#[tokio::test]
async fn history_and_the_journal_can_share_a_database() {
    for (name, journal_first) in [("shared_journal_first", true), ("shared_history_first", false)] {
        let Some(scratch) = Scratch::new(name).await else { return };
        let store = Store::connect(&scratch.url, 0, 2).await.unwrap();
        if journal_first {
            store.migrate().await.unwrap();
        }
        for _ in 0..2 {
            scratch.projector(0).await;
            store.migrate().await.unwrap();
        }
        assert_eq!(store.last_seq().await.unwrap(), 0, "nobody has led yet");
        let holder = format!("history-{journal_first}");
        let leader = Store::connect_as(&scratch.url, 0, &holder).await.unwrap();
        leader.keep_fact_partitions().await.unwrap();
        let lease = Duration::from_secs(10);
        let held = leader.take_over(&holder, "a:1", lease).await.unwrap().unwrap();
        let fact = NewFact { at: held.now, kind: "test", payload: b"" };
        leader.append(held.epoch, 0, &[fact, fact], &[], lease).await.unwrap();
        assert_eq!(store.last_seq().await.unwrap(), 2);

        let mut projector = scratch.projector(0).await;
        assert_eq!(projector.cursor(), 0, "history has a cursor of its own");
        projector.apply(&scripted()).await.unwrap();
        let sql = "select schemaname || '.' || tablename from pg_tables
                   where tablename in ('fact', 'run', '_sqlx_migrations') order by 1";
        let tables: Vec<String> = sqlx::query_scalar(sql).fetch_all(&scratch.pool).await.unwrap();
        assert_eq!(tables, ["history._sqlx_migrations", "history.run", "public._sqlx_migrations", "public.fact"]);
        scratch.drop().await;
    }
}
