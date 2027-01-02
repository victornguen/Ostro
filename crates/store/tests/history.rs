//! Run history against a real Postgres. Needs `TEST_DATABASE_URL`, and says so when it is missing.
//!
//! What history must hold is told by the core's own fold: every journal here folds, so none tells of what the core
//! never writes, and what is not foldable cannot be asserted by mistake.
#![allow(clippy::unwrap_used)]

mod kit;

use std::collections::{BTreeMap, BTreeSet};
use std::task::Poll;
use std::time::{Duration, Instant};

use ostro_core::fact::{Cause, Data, Fact, Feature, Ref, RunEnd, SkipReason, Token, Trigger, Value};
use ostro_core::ir::Flow;
use ostro_core::model::{Ms, RunId};
use ostro_core::state::{Run, State, TaskState};
use ostro_store::{
    Blame, EndedRun, FailedTask, Gap, History, MOST_ATTEMPTS, MOST_OUTPUT_BYTES, NewFact, OldRuns, Outcome,
    PastAttempt, PastOutputs, PastTask, Pinned, Projector, Reach, Store, StoreError, Wanted,
};
use serde_json::{Value as Json, json};
use sqlx::PgPool;

/// A database of its own for each test, named apart from the other suites'. A test that fails leaves it to be looked
/// at; the next run of the test drops it.
struct Scratch {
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
        kit::create(&admin, &name).await;
        let url = format!("{}/{name}", admin_url.rsplit_once('/').unwrap().0);
        let pool = PgPool::connect(&url).await.unwrap();
        Some(Self { url, pool })
    }

    async fn drop(self) {
        kit::drop(&self.url).await;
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
    flow_of("f", version, tasks)
}

fn flow_of(id: &str, version: &str, tasks: &[&str]) -> Flow {
    let task = |id: &&str| {
        json!({"id": id, "kind": "python", "entrypoint": "pkg.mod:t", "code_hash": "h", "inputs": [], "after": [],
               "outputs": [], "retry": {"max_attempts": 9, "delay_ms": 0, "backoff": 1.0, "max_delay_ms": 0},
               "timeout_ms": null, "lease_ms": 1000, "limits": [], "resources": {}, "mode": "warm"})
    };
    let tasks: Vec<Json> = tasks.iter().map(task).collect();
    let ir = json!({"format": 2, "id": id, "namespace": "n", "version": version, "image": "i", "pool": "p",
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

    /// The schedule of flow `f`.
    fn paused(&mut self, paused: bool) -> &mut Self {
        self.add(|at| Fact::SchedulePaused { at, flow: "f".into(), paused })
    }

    fn registered(&mut self, flow: Flow) -> &mut Self {
        self.add(|at| Fact::FlowRegistered { at, flow })
    }

    fn created(&mut self, run: RunId, version: &str) -> &mut Self {
        self.created_as(run, "f", version, &format!("k{run}"))
    }

    fn created_as(&mut self, run: RunId, flow: &str, version: &str, key: &str) -> &mut Self {
        self.add(|at| Fact::RunCreated {
            at,
            run,
            flow: flow.into(),
            version: version.into(),
            key: key.into(),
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

    fn returned(&mut self, run: RunId, task: u16, attempt: u32, outputs: &[Data]) -> &mut Self {
        let token = Token { run, task, attempt, nonce: 7 };
        self.add(|at| Fact::TaskSucceeded { at, token, outputs: outputs.to_vec() })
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

fn inline(name: &str, value: Json) -> Data {
    Data { name: name.into(), value: Value::Inline(value) }
}

fn stored(name: &str) -> Data {
    let schema = json!({"columns": [["id", "int64"], ["a\0b", "string"]]});
    let (uri, version_id, checksum) = (format!("s3://b/{name}"), "v1".into(), "sha256:00".into());
    Data { name: name.into(), value: Value::Ref(Ref { uri, version_id, checksum, size: 1 << 40, schema }) }
}

/// Everything that can become of a task and its attempts, in few facts.
fn scripted() -> Vec<Fact> {
    let mut script = Script::default();
    script.enabled(Feature::AttemptTimes).registered(flow("1", &["a", "b", "c"])).registered(flow("0", &[]));
    script.created(1, "1").started(1);
    script.begun(1, 0, 1).failed(1, 0, Cause::User, true, None);
    script.enabled(Feature::FailureCause);
    script.begun(1, 0, 2).failed(1, 0, Cause::Infra, true, Some("no memory"));
    script.begun(1, 0, 3).suspected(1, 0, true).ready(1, 0);
    script.returned(1, 0, 3, &[inline("late", json!("a\0b")), stored("rows")]);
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

/// Has the runs end so many days and minutes ago.
async fn ended(scratch: &Scratch, runs: &[RunId], days: i64, minutes: i64) {
    let sql = "update history.run set ended_at_ms = (extract(epoch from now()) * 1000)::bigint - $2
               where run = any($1) and ended_at_ms is not null";
    let ago = (days * 24 * 60 + minutes) * 60_000;
    let done = sqlx::query(sql).bind(runs).bind(ago).execute(&scratch.pool).await.unwrap();
    assert_eq!(done.rows_affected(), runs.len() as u64);
}

/// The rows of a dump that are not of these runs.
fn without(dump: &[String], runs: &[RunId]) -> Vec<String> {
    let of = |row: &String| runs.iter().any(|run| row.contains(&format!("\"run\": {run},")));
    dump.iter().filter(|row| !of(row)).cloned().collect()
}

#[tokio::test]
async fn a_run_leaves_history_whole_once_it_ended_longer_ago_than_the_age() {
    let Some(scratch) = Scratch::new("removed").await else { return };
    let mut facts = scripted();
    let mut later = Script { facts: vec![], ..Script::default() };
    later.registered(flow("1", &["a", "b", "c"])).created(6, "1").started(6).begun(6, 0, 1);
    facts.extend(later.facts.split_off(1));
    project(&mut scratch.projector(0).await, &facts, 1_000).await;
    let history = History::new(&scratch.url, 0).unwrap();
    // One of each end, and the last that is old enough ended a minute before the age.
    ended(&scratch, &[2, 4], 90, 0).await;
    ended(&scratch, &[1], 40, 1).await;
    ended(&scratch, &[3, 5], 40, -1).await;
    let before = scratch.dump(0).await;
    let of_five = history.past(5).await.unwrap();

    let told = history.old_runs(40).await.unwrap();
    assert_eq!((told.gone, told.more), (3, false));
    assert_eq!(scratch.dump(0).await, before, "to ask removes nothing");
    let removed = history.remove_old_runs(40, 10).await.unwrap();
    assert_eq!(removed, told);
    let day = "select (now() at time zone 'utc' - interval '40 days 1 minute')::date::text";
    let day: String = sqlx::query_scalar(day).fetch_one(&scratch.pool).await.unwrap();
    assert_eq!(removed.up_to, Some(day));
    let left = scratch.dump(0).await;
    assert_eq!(left, without(&before, &[1, 2, 4]));
    assert!(left.len() < before.len() - 3, "tasks and attempts went with the runs");
    assert!(left.iter().any(|row| row.starts_with("attempt ") && row.contains("\"run\": 6,")), "{left:?}");

    // What is shown of the others is as it was, and of those removed there is nothing, as of a run that never was.
    let (_, runs) = history.ended(&Wanted { most: 50, ..Wanted::default() }).await.unwrap();
    assert_eq!(runs.iter().map(|run| run.run).collect::<Vec<_>>(), [5, 3]);
    let (_, runs, failed) = history.recent(Some("f"), 50, 0).await.unwrap();
    assert_eq!((runs.len(), failed), (2, 0), "the only run that failed is gone");
    assert_eq!(history.past(5).await.unwrap(), of_five);
    assert_eq!(of_five.1.unwrap().attempts_left_out, 0);
    for run in [1, 2, 4, 99] {
        assert!(history.past(run).await.unwrap().1.is_none() && history.pinned(run).await.unwrap().1.is_none());
    }
    assert_eq!(history.remove_old_runs(40, 10).await.unwrap(), OldRuns::default());
    scratch.drop().await;
}

/// A late result, or an attempt that is given up late, can come after the run ended.
#[tokio::test]
async fn a_late_fact_of_a_removed_run_brings_nothing_back() {
    let Some(scratch) = Scratch::new("removed_late").await else { return };
    let mut projector = scratch.projector(0).await;
    project(&mut projector, &scripted(), 1_000).await;
    let history = History::new(&scratch.url, 0).unwrap();
    assert_eq!(history.remove_old_runs(40, 10).await.unwrap().gone, 5);
    let left = without(&scratch.dump(0).await, &[]);
    let mut late = Script::default();
    late.registered(flow("1", &["a", "b", "c"])).created(1, "1").started(1).begun(1, 0, 1).suspected(1, 0, true);
    late.returned(1, 0, 1, &[inline("late", json!(1))]).ready(1, 1).skipped(1, 2, SkipReason::UpstreamFailed);
    // Without the facts that make the run.
    for fact in &late.facts[2..] {
        projector.apply(std::slice::from_ref(fact)).await.unwrap();
    }
    let rows = |dump: Vec<String>| dump.into_iter().filter(|row| !row.starts_with("projected")).collect::<Vec<_>>();
    assert_eq!(rows(scratch.dump(0).await), rows(left));
    scratch.drop().await;
}

#[tokio::test]
async fn so_many_runs_go_at_a_time_and_the_oldest_first() {
    let Some(scratch) = Scratch::new("removed_batches").await else { return };
    let history = History::new(&scratch.url, 0).unwrap();
    assert_eq!(history.old_runs(1).await.unwrap(), OldRuns::default(), "nobody has written any yet");
    assert_eq!(history.remove_old_runs(1, 2).await.unwrap(), OldRuns::default());
    assert_eq!(history.remove_unused_versions().await.unwrap(), 0);
    project(&mut scratch.projector(0).await, &scripted(), 1_000).await;
    let told = history.old_runs(1).await.unwrap();
    assert_eq!((told.gone, told.up_to.as_deref()), (5, Some("1970-01-01")));
    for (gone, more, left) in [(2, true, &[3, 4, 5][..]), (2, true, &[5]), (1, false, &[])] {
        let removed = history.remove_old_runs(1, 2).await.unwrap();
        assert_eq!((removed.gone, removed.more), (gone, more));
        assert_eq!(scratch.runs().await.iter().map(|run| run.0).collect::<Vec<_>>(), left);
    }
    scratch.drop().await;
}

/// A run with thousands of tasks takes longer than one with five.
#[tokio::test]
async fn large_runs_go_fewer_at_a_time() {
    let Some(scratch) = Scratch::new("removed_large").await else { return };
    project(&mut scratch.projector(0).await, &scripted(), 1_000).await;
    sqlx::raw_sql("update history.run set tasks = case run when 1 then 30000 when 5 then 9000 else 7000 end")
        .execute(&scratch.pool)
        .await
        .unwrap();
    let history = History::new(&scratch.url, 0).unwrap();
    for (gone, more) in [(1, true), (2, true)] {
        let removed = history.remove_old_runs(1, 1_000).await.unwrap();
        assert_eq!((removed.gone, removed.more), (gone, more));
    }
    // Whoever asks for fewer runs, as those took too long, gets fewer also where the tasks were what limited them.
    let removed = history.remove_old_runs(1, 500).await.unwrap();
    assert_eq!((removed.gone, removed.more), (1, true));
    scratch.drop().await;
}

/// Postgres ends the removal itself. Whoever asked is told so, and can ask for fewer.
#[tokio::test]
async fn a_removal_that_takes_too_long_removes_nothing_and_says_so() {
    let Some(scratch) = Scratch::new("removed_slow").await else { return };
    project(&mut scratch.projector(0).await, &scripted(), 1_000).await;
    let slow = "create function slow() returns trigger language plpgsql as $$ begin
                    perform pg_sleep(case old.run when 1 then 0.9 else 3 end); return old;
                end $$;
                create trigger slow before delete on history.run for each row execute function slow()";
    sqlx::raw_sql(slow).execute(&scratch.pool).await.unwrap();
    let (history, before) = (History::new(&scratch.url, 0).unwrap(), scratch.dump(0).await);
    let refused = history.remove_old_runs(1, 1_000).await.unwrap_err();
    assert!(refused.cancelled() && !refused.locked(), "{refused:?}");
    assert_eq!(scratch.dump(0).await, before);
    assert_eq!(history.remove_old_runs(1, 1).await.unwrap().gone, 1);
    // One that does not go by itself either is named.
    let refused = history.remove_old_runs(1, 1).await.unwrap_err();
    assert!(matches!(&refused, StoreError::LargeRun { run: 2, flow } if flow == "f"), "{refused:?}");
    scratch.drop().await;
}

/// The version and when it was registered.
async fn versions(scratch: &Scratch) -> Vec<(String, Option<i64>)> {
    let sql = "select version, registered_at_ms from history.flow_version where flow = 'f' order by version";
    sqlx::query_as(sql).fetch_all(&scratch.pool).await.unwrap()
}

#[tokio::test]
async fn a_version_leaves_after_its_last_run_unless_it_is_the_newest() {
    let Some(scratch) = Scratch::new("removed_versions").await else { return };
    let mut script = Script::default();
    script.registered(flow("1", &["a"])).registered(flow("2", &["a", "b"])).registered(flow("3", &["a"]));
    for (run, version) in [(1, "1"), (2, "1"), (3, "2"), (4, "3")] {
        script.created(run, version).run_cancelling(run).finished(run, RunEnd::Cancelled);
    }
    project(&mut scratch.projector(0).await, &script.facts, 1_000).await;
    let history = History::new(&scratch.url, 0).unwrap();
    let names = async || versions(&scratch).await.into_iter().map(|row| row.0).collect::<Vec<_>>();
    for (removed, left) in [(0, &["1", "2", "3"][..]), (1, &["2", "3"]), (1, &["3"]), (0, &["3"])] {
        assert_eq!(history.remove_unused_versions().await.unwrap(), removed);
        assert_eq!(names().await, left);
        let runs = if removed == 0 { 2 } else { 1 };
        history.remove_old_runs(1, runs).await.unwrap();
    }
    assert!(scratch.runs().await.is_empty());
    scratch.drop().await;
}

/// The core says once of a version that it is registered. When an older one is made current again, its next run names
/// it and nothing else does.
#[tokio::test]
async fn a_run_of_a_version_that_had_left_is_kept_once_the_version_is_put_back() {
    let Some(scratch) = Scratch::new("removed_version_again").await else { return };
    let mut script = Script::default();
    script.registered(flow("1", &["a", "b"])).registered(flow("2", &["a"]));
    script.created(1, "1").run_cancelling(1).finished(1, RunEnd::Cancelled);
    let mut projector = scratch.projector(0).await;
    project(&mut projector, &script.facts, 1_000).await;
    let history = History::new(&scratch.url, 0).unwrap();
    assert_eq!(history.remove_old_runs(1, 10).await.unwrap().gone, 1);
    assert_eq!(history.remove_unused_versions().await.unwrap(), 1);

    let seen = script.facts.len();
    script.created(2, "1").run_cancelling(2).finished(2, RunEnd::Cancelled);
    let (again, cursor) = (&script.facts[seen..], projector.cursor());
    assert!(matches!(projector.apply(again).await, Err(StoreError::NoVersion)));
    assert_eq!((scratch.runs().await, projector.cursor()), (vec![], cursor), "nothing was written");
    // Of all that the caller knows only what these facts name comes back, and the same projector goes on.
    let (first, second) = (flow("1", &["a", "b"]), flow("2", &["a"]));
    let never_named = flow("9", &["a"]);
    projector.apply_with(again, &[&second, &first, &never_named]).await.unwrap();
    assert_eq!(versions(&scratch).await, [("1".to_owned(), None), ("2".to_owned(), Some(20))]);
    let past = history.past(2).await.unwrap().1.unwrap();
    assert_eq!((past.version.as_str(), past.run.tasks), ("1", 2));
    // It is no newer than it was.
    assert_eq!(history.remove_old_runs(1, 10).await.unwrap().gone, 1);
    assert_eq!(history.remove_unused_versions().await.unwrap(), 1);
    scratch.drop().await;
}

/// Only a run without its version is helped by putting the version back. Another column that is empty is another error.
#[tokio::test]
async fn another_empty_column_is_not_taken_for_a_missing_version() {
    let Some(scratch) = Scratch::new("removed_column").await else { return };
    let mut projector = scratch.projector(0).await;
    sqlx::raw_sql("alter table history.run alter started_at_ms set not null").execute(&scratch.pool).await.unwrap();
    let facts = scripted();
    let created = facts.iter().position(|fact| matches!(fact, Fact::RunCreated { .. })).unwrap();
    let refused = projector.apply(&facts[..=created]).await.unwrap_err();
    assert!(
        matches!(&refused, StoreError::Database(error) if error.to_string().contains("started_at_ms")),
        "{refused:?}"
    );
    drop(projector);
    scratch.drop().await;
}

/// A batch of the writer that is open and makes a run of a version which nothing else uses: unseen from outside, it must
/// not lose its version, nor may its facts be of a run that goes meanwhile.
#[tokio::test]
async fn nothing_leaves_while_a_batch_of_the_writer_is_open() {
    let Some(scratch) = Scratch::new("removed_beside").await else { return };
    let mut script = Script::default();
    script.registered(flow("1", &["a"])).registered(flow("2", &["a"]));
    script.created(1, "2").run_cancelling(1).finished(1, RunEnd::Cancelled);
    project(&mut scratch.projector(0).await, &script.facts, 1_000).await;
    let history = History::new(&scratch.url, 0).unwrap();
    let mut batch = scratch.pool.begin().await.unwrap();
    // As every build of it begins one.
    let sql = "update history.projected set seq = seq + 3 where shard = 0;
               insert into history.run (shard, run, flow, version, key, generation, trigger, params_json, created_at_ms,
                                        ended_at_ms, state, tasks)
               values (0, 2, 'f', '1', 'k2', 1, 'manual', '{}', 60, 60, 'cancelled', 1)";
    sqlx::raw_sql(sql).execute(&mut *batch).await.unwrap();
    for refused in [history.remove_unused_versions().await.err(), history.remove_old_runs(1, 10).await.err()] {
        assert!(refused.as_ref().is_some_and(StoreError::locked), "{refused:?}");
    }
    batch.commit().await.unwrap();
    assert_eq!(history.remove_unused_versions().await.unwrap(), 0);
    assert_eq!(history.past(2).await.unwrap().1.unwrap().version, "1");
    scratch.drop().await;
}

/// Somebody ends a removal while it waits for the writer. In Postgres that says nothing of a lock, which has a limit of
/// its own. YugabyteDB ends the wait by the statement's limit, and its error is the same as this one.
#[tokio::test]
async fn a_removal_that_is_cancelled_while_it_waits_was_kept_out_only_in_yugabyte() {
    let Some(scratch) = Scratch::new("removed_cancelled").await else { return };
    drop(scratch.projector(0).await);
    let history = History::new(&scratch.url, 0).unwrap();
    let yugabyte = kit::yugabyte(&scratch.pool).await;
    let mut batch = scratch.pool.begin().await.unwrap();
    sqlx::query("select from history.projected for update").execute(&mut *batch).await.unwrap();
    let removal = tokio::spawn(async move { history.remove_old_runs(1, 10).await });
    let removing = "query like 'select from projected%'";
    kit::until_waiting(&scratch.pool, removing, 1).await;
    let cancel = format!(
        "select count(pg_cancel_backend(pid)) from pg_stat_activity
                          where datname = current_database() and pid <> pg_backend_pid() and {removing}"
    );
    let cancelled: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(cancel)).fetch_one(&scratch.pool).await.unwrap();
    assert_eq!(cancelled, 1);
    let refused = removal.await.unwrap().unwrap_err();
    assert_eq!((refused.locked(), refused.cancelled()), (yugabyte, !yugabyte), "{refused:?}");
    batch.rollback().await.unwrap();
    scratch.drop().await;
}

/// History that is built anew with an age shorter than the journal's: what it writes is too old already.
#[tokio::test(flavor = "multi_thread")]
async fn a_writer_that_catches_up_and_a_removal_do_not_fight() {
    let Some(scratch) = Scratch::new("removed_catching_up").await else { return };
    let mut script = Script::default();
    script.registered(flow("1", &["a", "b"])).registered(flow("2", &["a"]));
    for run in 1..=300 {
        let version = if run % 3 == 0 { "1" } else { "2" };
        script.created(run, version).started(run).begun(run, 0, 1).failed(run, 0, Cause::User, true, None);
        script.begun(run, 0, 2).succeeded(run, 0, 2);
        if version == "1" {
            script.begun(run, 1, 1).succeeded(run, 1, 1);
        }
        script.finished(run, RunEnd::Succeeded);
    }
    script.created(301, "1").started(301).begun(301, 0, 1);
    let mut projector = scratch.projector(0).await;
    let facts = script.facts.clone();
    // Batches that end within a run.
    let writer = tokio::spawn(async move { project(&mut projector, &facts, 7).await });
    let history = History::new(&scratch.url, 0).unwrap();
    let (mut gone, mut beside) = (0, 0);
    loop {
        let written = writer.is_finished();
        match history.remove_old_runs(1, 20).await {
            Ok(removed) => {
                gone += removed.gone;
                beside += i32::from(!written && removed.gone > 0);
                if written && removed.gone == 0 {
                    break;
                }
            }
            Err(error) => assert!(error.locked(), "{error}"),
        }
    }
    writer.await.unwrap();
    assert!(beside > 3, "only {beside} batches went beside the writer");
    assert_eq!(gone, 300);
    assert_eq!(scratch.runs().await, [(301, "running".to_owned(), 2, 0)]);
    assert_eq!(scratch.tasks().await, [(301, 0, "a".to_owned())]);
    assert_eq!(scratch.attempts().await.len(), 1);
    assert!(history.ended(&Wanted { most: 50, ..Wanted::default() }).await.unwrap().1.is_empty());
    scratch.drop().await;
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
    outputs_json: Option<String>,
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
                          t.ended_at_ms, a.assigned_at_ms as assigned, a.started_at_ms as started, t.outputs_json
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
            let outputs = row.outputs_json.as_ref().map(|text| serde_json::from_str::<Vec<Data>>(text).unwrap());
            let expected = (task.state == TaskState::Succeeded).then(|| task.outputs.clone());
            assert_eq!(outputs, expected, "{what}: recorded if it succeeded, and only then");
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

/// A pause is about what a flow's schedule does next, and history is about runs.
#[tokio::test]
async fn a_pause_of_a_schedule_changes_no_row() {
    let Some(scratch) = Scratch::new("paused").await else { return };
    let mut script = Script::default();
    script.enabled(Feature::SchedulePause).registered(flow("1", &["a"])).created(1, "1").started(1).begun(1, 0, 1);
    let read = script.facts.len();
    script.paused(true).paused(false);
    let mut projector = scratch.projector(0).await;
    project(&mut projector, &script.facts[..read], 100).await;
    // How far history has read is a row too, and moves with every fact.
    let rows = async || {
        let mut rows = scratch.dump(0).await;
        rows.retain(|row| !row.starts_with("projected "));
        rows
    };
    let before = rows().await;
    assert_eq!(before.len(), 4, "a version, a run, a task and an attempt: {before:?}");
    project(&mut projector, &script.facts[read..], 1).await;
    assert_eq!(rows().await, before);
    assert_eq!(projector.cursor(), script.facts.len() as i64);
    drop(projector);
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
    projector.skip_to(50, script.facts[49].at(), &known.each_ref(), false).await.unwrap();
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
    projector.skip_to(gone as i64 + 1, script.facts[gone].at(), &[&flow("1", &["a"])], false).await.unwrap();
    projector.apply(&script.facts[gone..]).await.unwrap();
    assert_eq!(blamed(&scratch).await, [None, Some("platform".to_owned()), Some("task".to_owned())]);
    let from: Option<i64> =
        sqlx::query_scalar("select from_ms from history.gap").fetch_one(&scratch.pool).await.unwrap();
    assert_eq!(from, None, "history held nothing before it");
    scratch.drop().await;
}

/// The state that knows of the feature is the one of a snapshot, which may be later than the gap's end: then the fact
/// that enabled the feature is still to come, and what failed before it was not told apart.
#[tokio::test]
async fn after_a_gap_causes_are_told_from_the_feature_on() {
    let task = || Some("task".to_owned());
    let platform = || Some("platform".to_owned());
    // Enabled in the gap, and after it.
    for (name, in_gap, by) in [
        ("told_in_gap", true, [platform(), task(), Some("lost".to_owned()), platform(), task()]),
        ("told_after_gap", false, [None, None, Some("lost".to_owned()), platform(), task()]),
    ] {
        // In one batch, one by one, and with the feature at a batch's beginning.
        for batch in [1000, 1, 7] {
            let Some(scratch) = Scratch::new(name).await else { return };
            let mut script = Script::default();
            script.registered(flow("1", &["a"]));
            if in_gap {
                script.enabled(Feature::FailureCause);
            }
            let gone = script.facts.len();
            script.created(1, "1").started(1);
            script.begun(1, 0, 1).failed(1, 0, Cause::Infra, true, None);
            script.begun(1, 0, 2).failed(1, 0, Cause::User, true, None);
            script.begun(1, 0, 3).suspected(1, 0, true);
            if !in_gap {
                script.enabled(Feature::FailureCause);
            }
            script.begun(1, 0, 4).failed(1, 0, Cause::Infra, true, None);
            script.begun(1, 0, 5).failed(1, 0, Cause::User, false, None).finished(1, RunEnd::Failed);
            let mut projector = scratch.projector(0).await;
            let (next, known) = (gone as i64 + 1, flow("1", &["a"]));
            projector.skip_to(next, script.facts[gone].at(), &[&known], true).await.unwrap();
            // Another shard's attempts are of another journal.
            let mut other = scratch.projector(1).await;
            other.skip_to(next, script.facts[gone].at(), &[&known], true).await.unwrap();
            other.apply(&script.facts[gone..gone + 6]).await.unwrap();
            let others = scratch.dump(1).await;
            for facts in script.facts[gone..].chunks(batch) {
                projector.apply(facts).await.unwrap();
            }
            assert_eq!(blamed(&scratch).await, by, "{name}, batches of {batch}");
            assert_eq!(scratch.dump(1).await, others);
            scratch.drop().await;
        }
    }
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
    let moved = projector.skip_to(50, 500, &[&flow("9", &[])], false).await;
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

/// Shard 0's history of these facts, to read.
async fn held(scratch: &Scratch, facts: &[Fact]) -> History {
    project(&mut scratch.projector(0).await, facts, 1000).await;
    History::new(&scratch.url, 0).unwrap()
}

/// Every run that ended, if there are not more than a thousand.
fn all<'a>() -> Wanted<'a> {
    Wanted { most: 1000, ..Wanted::default() }
}

async fn listed(history: &History, wanted: Wanted<'_>) -> Vec<RunId> {
    history.ended(&wanted).await.unwrap().1.iter().map(|run| run.run).collect()
}

#[tokio::test]
async fn pages_follow_one_another_without_loss_or_repeat() {
    let Some(scratch) = Scratch::new("pages").await else { return };
    let mut script = Script::default();
    script.registered(flow("0", &[]));
    for run in 1..=120 {
        script.created(run, "0").started(run);
    }
    // The middle third ended at one and the same time, across the end of a page.
    let (mut ends, mut same) = (Vec::new(), None);
    for run in 1..=120 {
        let end = if run % 7 == 0 { RunEnd::Cancelled } else { RunEnd::Succeeded };
        script.add(|at| {
            let at = if (41..=80).contains(&run) { *same.get_or_insert(at) } else { at };
            ends.push((at, run));
            Fact::RunFinished { at, run, end }
        });
    }
    let history = held(&scratch, &script.facts).await;
    ends.sort_by(|a, b| b.cmp(a));
    let whole: Vec<RunId> = ends.iter().map(|&(_, run)| run).collect();
    assert_eq!(listed(&history, all()).await, whole);

    let (mut joined, mut sizes, mut before) = (Vec::new(), Vec::new(), None);
    loop {
        let (_, page) = history.ended(&Wanted { most: 50, before, ..all() }).await.unwrap();
        let Some(last) = page.last() else { break };
        before = Some((last.ended_at, last.run));
        sizes.push(page.len());
        joined.extend(page.iter().map(|run| run.run));
        assert!(joined.len() <= whole.len(), "a page repeats");
    }
    assert_eq!((sizes, joined), (vec![50, 50, 20], whole));
    scratch.drop().await;
}

#[tokio::test]
async fn each_filter_alone_and_together() {
    use RunEnd::{Cancelled, Failed, Succeeded};
    let Some(scratch) = Scratch::new("filters").await else { return };
    let mut script = Script::default();
    script.registered(flow_of("f", "0", &[])).registered(flow_of("g", "0", &[]));
    let runs = [
        ("f", "A-1", Succeeded),
        ("f", "a-2", Failed),
        ("g", "a-3", Cancelled),
        ("g", "ab", Succeeded),
        ("f", "%_x", Succeeded),
        ("g", "%_y", Failed),
        ("f", "%ax", Cancelled),
    ];
    for (run, (flow, key, end)) in (1..).zip(runs) {
        script.created_as(run, flow, "0", key).started(run).finished(run, end);
    }
    let history = held(&scratch, &script.facts).await;
    let (_, rows) = history.ended(&all()).await.unwrap();
    let ended = |run: RunId| rows.iter().find(|row| row.run == run).unwrap().ended_at;
    let flow = |flow| Wanted { flow: Some(flow), ..all() };
    let key = |start| Wanted { key_start: Some(start), ..all() };
    let ends = |ends| Wanted { ends, ..all() };
    let before = |time, run| Wanted { before: Some((time, run)), ..all() };

    for (what, wanted, expected) in [
        ("everything", all(), vec![7, 6, 5, 4, 3, 2, 1]),
        ("a flow", flow("f"), vec![7, 5, 2, 1]),
        ("a flow nobody has", flow("h"), vec![]),
        ("one end", ends(&[Failed]), vec![6, 2]),
        ("two ends", ends(&[Cancelled, Succeeded]), vec![7, 5, 4, 3, 1]),
        ("an end twice", ends(&[Failed, Failed]), vec![6, 2]),
        ("what a pattern would read otherwise", key("%_"), vec![6, 5]),
        ("a small letter", key("a"), vec![4, 3, 2]),
        ("a capital", key("A"), vec![1]),
        ("before a time", before(ended(4), 0), vec![3, 2, 1]),
        ("before a time and a run", before(ended(4), 5), vec![4, 3, 2, 1]),
        ("at most", Wanted { most: 2, ..all() }, vec![7, 6]),
        (
            "all of them",
            Wanted { flow: Some("g"), ends: &[Failed, Cancelled], key_start: Some("a"), ..before(ended(7), 0) },
            vec![3],
        ),
        ("a flow, a key and a time", Wanted { flow: Some("f"), key_start: Some("%"), ..before(ended(7), 0) }, vec![5]),
    ] {
        assert_eq!(listed(&history, wanted).await, expected, "{what}");
    }
    assert!(listed(&History::new(&scratch.url, 1).unwrap(), all()).await.is_empty(), "another shard's");
    scratch.drop().await;
}

#[tokio::test]
async fn recent_counts_failures_from_the_moment_on() {
    use RunEnd::{Cancelled, Failed, Succeeded};
    let Some(scratch) = Scratch::new("recent").await else { return };
    let mut script = Script::default();
    script.registered(flow_of("f", "0", &[])).registered(flow_of("g", "0", &[]));
    // They end in the order of their numbers, each at a time of its own.
    let runs = [("f", Failed), ("f", Failed), ("f", Failed), ("f", Cancelled), ("g", Failed), ("f", Succeeded)];
    for (run, (flow, end)) in (1..).zip(runs) {
        script.created_as(run, flow, "0", &format!("k{run}")).started(run).finished(run, end);
    }
    let history = held(&scratch, &script.facts).await;
    let (reach, rows) = history.ended(&all()).await.unwrap();
    let second = rows.iter().find(|row| row.run == 2).unwrap().ended_at;

    // Failed one before the moment, one at it and one after it in `f`, one after it in `g`.
    for (flow, since, failed) in [
        (Some("f"), second, 2),
        (None, second, 3),
        (Some("f"), second + 1, 1),
        (Some("g"), second, 1),
        (None, 0, 4),
        (Some("h"), 0, 0),
    ] {
        let (of, none, counted) = history.recent(flow, 0, since).await.unwrap();
        assert_eq!((of, none, counted), (reach.clone(), vec![], failed), "{flow:?} since {since}");
    }
    // The rows are those that `ended` lists, whenever they ended.
    for (flow, most, expected) in [(Some("f"), 3, vec![6, 4, 3]), (None, 50, vec![6, 5, 4, 3, 2, 1])] {
        let (_, latest, failed) = history.recent(flow, most, second).await.unwrap();
        assert_eq!(latest, history.ended(&Wanted { flow, most, ..Wanted::default() }).await.unwrap().1);
        assert_eq!(latest.iter().map(|run| run.run).collect::<Vec<_>>(), expected);
        assert_eq!(failed, if flow.is_some() { 2 } else { 3 });
    }
    let other = History::new(&scratch.url, 1).unwrap().recent(None, 50, 0).await.unwrap();
    assert_eq!((other.1, other.2), (vec![], 0), "another shard's");
    scratch.drop().await;
}

#[tokio::test]
async fn an_unfinished_run_is_neither_listed_nor_returned() {
    let Some(scratch) = Scratch::new("unfinished").await else { return };
    let mut script = Script::default();
    script.registered(flow("1", &["a"]));
    script.created(1, "1"); // queued
    script.created(2, "1").started(2).begun(2, 0, 1);
    script.created(3, "1").started(3).run_cancelling(3);
    script.created(4, "1").run_cancelling(4).finished(4, RunEnd::Cancelled);
    let history = held(&scratch, &script.facts).await;
    assert_eq!(listed(&history, all()).await, [4]);
    for run in [1, 2, 3, 99] {
        assert_eq!(history.past(run).await.unwrap().1, None, "run {run}");
    }
    assert!(history.past(4).await.unwrap().1.is_some());
    assert_eq!(History::new(&scratch.url, 1).unwrap().past(4).await.unwrap().1, None, "another shard's");
    scratch.drop().await;
}

#[tokio::test]
async fn a_failed_run_names_the_task_that_failed_first() {
    let Some(scratch) = Scratch::new("failed").await else { return };
    let mut script = Script::default();
    script.registered(flow("1", &["a", "b", "c"]));
    // Told no cause yet.
    script.created(1, "1").started(1).begun(1, 0, 1).failed(1, 0, Cause::User, false, None);
    script.skipped(1, 1, SkipReason::NotTaken).skipped(1, 2, SkipReason::NotTaken).finished(1, RunEnd::Failed);
    script.enabled(Feature::FailureCause);
    // The last by position fails first.
    script.created(2, "1").started(2).begun(2, 0, 1).begun(2, 1, 1).begun(2, 2, 1);
    script.failed(2, 2, Cause::User, true, Some("once")).begun(2, 2, 2);
    script.failed(2, 2, Cause::User, false, Some("c broke"));
    let third_failed = script.facts.last().unwrap().at();
    script.failed(2, 1, Cause::Infra, false, Some("b broke")).succeeded(2, 0, 1).finished(2, RunEnd::Failed);
    // Two at the same time: the first by position.
    script.created(3, "1").started(3).begun(3, 0, 1).begun(3, 1, 1).begun(3, 2, 1).succeeded(3, 2, 1);
    let same = script.facts.last().unwrap().at() + 1;
    for task in [1, 0] {
        script.add(|_| Fact::TaskFailed { at: same, run: 3, task, cause: Cause::Infra, retry_at: None, reason: None });
    }
    script.finished(3, RunEnd::Failed);
    // An agent that stopped answering.
    script.created(4, "1").started(4).begun(4, 1, 1).suspected(4, 1, false);
    let lost = script.facts.last().unwrap().at();
    script.skipped(4, 0, SkipReason::NotTaken).skipped(4, 2, SkipReason::NotTaken).finished(4, RunEnd::Failed);
    // Neither a run that succeeded after a failure nor a cancelled one failed by a task.
    script.created(5, "1").started(5).begun(5, 0, 1).failed(5, 0, Cause::User, true, None);
    script.begun(5, 0, 2).succeeded(5, 0, 2);
    script.skipped(5, 1, SkipReason::NotTaken).skipped(5, 2, SkipReason::NotTaken).finished(5, RunEnd::Succeeded);
    script.created(6, "1").started(6).begun(6, 0, 1).failed(6, 0, Cause::User, false, None);
    script.skipped(6, 1, SkipReason::NotTaken).skipped(6, 2, SkipReason::NotTaken).finished(6, RunEnd::Cancelled);
    let history = held(&scratch, &script.facts).await;

    let (_, rows) = history.ended(&all()).await.unwrap();
    let failed: BTreeMap<RunId, Option<FailedTask>> = rows.iter().map(|row| (row.run, row.failed.clone())).collect();
    let task = |id: &str, attempts, ended_at, by, reason: Option<&str>| {
        let reason = reason.map(str::to_owned);
        Some(FailedTask { id: id.into(), attempts, agent: format!("agent-{attempts}"), ended_at, by, reason })
    };
    let first_failed = failed[&1].as_ref().unwrap().ended_at;
    assert_eq!(failed[&1], task("a", 1, first_failed, None, None));
    assert_eq!(failed[&2], task("c", 2, third_failed, Some(Blame::Task), Some("c broke")));
    assert_eq!(failed[&3], task("a", 1, same, Some(Blame::Platform), None));
    assert_eq!(failed[&4], task("b", 1, lost, Some(Blame::Lost), None));
    assert_eq!((&failed[&5], &failed[&6]), (&None, &None));
    // One run alone says the same of itself as the list does.
    for row in rows {
        assert_eq!(history.past(row.run).await.unwrap().1.unwrap().run, row);
    }
    scratch.drop().await;
}

#[tokio::test]
async fn a_run_is_returned_with_every_attempt() {
    let Some(scratch) = Scratch::new("past").await else { return };
    let mut script = Script::default();
    let params = json!({"day": "d"});
    script.enabled(Feature::FailureCause).registered(flow("1", &["a", "b"]));
    script.add(|at| Fact::RunCreated {
        at,
        run: 1,
        flow: "f".into(),
        version: "1".into(),
        key: "k".into(),
        partition: Some("p".into()),
        generation: 3,
        params: params.clone(),
        trigger: Trigger::Schedule,
    });
    script.started(1).begun(1, 0, 1).suspected(1, 0, true);
    script.begun(1, 0, 2).failed(1, 0, Cause::Infra, true, Some("no memory"));
    script.begun(1, 0, 3).failed(1, 0, Cause::User, false, Some("bad"));
    script.skipped(1, 1, SkipReason::UpstreamFailed).finished(1, RunEnd::Failed);
    // And the other ways an attempt ends.
    script.created(2, "1").started(2).ready(2, 0).assigned(2, 0, 1).abandoned(2, 0).assigned(2, 0, 2);
    script.add(|at| Fact::TaskRunning { at, run: 2, task: 0 }).succeeded(2, 0, 2);
    script.begun(2, 1, 1).run_cancelling(2).cancelling(2, 1).cancelled(2, 1).finished(2, RunEnd::Cancelled);
    let history = held(&scratch, &script.facts).await;

    let (reach, past) = history.past(1).await.unwrap();
    assert_eq!(reach, history.ended(&all()).await.unwrap().0);
    let past = past.unwrap();
    let failed = FailedTask {
        id: "a".into(),
        attempts: 3,
        agent: "agent-3".into(),
        ended_at: 160,
        by: Some(Blame::Task),
        reason: Some("bad".into()),
    };
    let run = EndedRun {
        run: 1,
        flow: "f".into(),
        key: "k".into(),
        end: RunEnd::Failed,
        created_at: 30,
        started_at: Some(40),
        ended_at: 180,
        tasks: 2,
        tasks_done: 2,
        failed: Some(failed),
    };
    assert_eq!(past.run, run);
    let about = (&*past.version, past.partition.as_deref(), past.generation, &*past.trigger, &*past.params_json);
    assert_eq!(about, ("1", Some("p"), 3, "schedule", &*params.to_string()));
    assert_eq!(serde_json::from_str::<Flow>(&past.graph_json).unwrap(), flow("1", &["a", "b"]));
    let task = |position, state: &str, attempts, user_failures, infra_failures, ended_at| PastTask {
        position,
        state: state.into(),
        attempts,
        user_failures,
        infra_failures,
        ended_at: Some(ended_at),
    };
    assert_eq!(past.tasks, [task(0, "failed", 3, 1, 2, 160), task(1, "upstream_failed", 0, 0, 0, 170)]);
    let attempt = |number: i64, assigned_at, ended_at, by, reason: Option<&str>| PastAttempt {
        position: 0,
        number,
        agent: format!("agent-{number}"),
        assigned_at,
        started_at: Some(assigned_at + 10),
        ended_at: Some(ended_at),
        outcome: Some(Outcome::Failed),
        failed_by: Some(by),
        reason: reason.map(str::to_owned),
    };
    let attempts = [
        attempt(1, 60, 80, Blame::Lost, None),
        attempt(2, 100, 120, Blame::Platform, Some("no memory")),
        attempt(3, 140, 160, Blame::Task, Some("bad")),
    ];
    assert_eq!((past.attempts.as_slice(), past.attempts_left_out), (&attempts[..], 0));

    let past = history.past(2).await.unwrap().1.unwrap();
    let outcomes: Vec<_> = past.attempts.iter().map(|a| (a.position, a.number, a.outcome, a.failed_by)).collect();
    let outcome = |position, number, outcome| (position, number, Some(outcome), None);
    assert_eq!(
        outcomes,
        [outcome(0, 1, Outcome::Abandoned), outcome(0, 2, Outcome::Succeeded), outcome(1, 1, Outcome::Cancelled)]
    );
    scratch.drop().await;
}

/// Four tasks: one whose attempt had counted as lost returns late, one returns nothing, one fails and one is skipped.
fn returning() -> Vec<Fact> {
    let mut script = Script::default();
    script.registered(flow("1", &["late", "nothing", "fails", "skipped"])).created(1, "1").started(1);
    script.begun(1, 0, 1).suspected(1, 0, true).ready(1, 0);
    script.returned(1, 0, 1, &[inline("zero", json!({"a\0": "b\0", "n": 0.1})), stored("rows")]);
    script.begun(1, 1, 1).succeeded(1, 1, 1).begun(1, 2, 1).failed(1, 2, Cause::User, false, None);
    script.skipped(1, 3, SkipReason::UpstreamFailed);
    script.facts
}

#[tokio::test]
async fn outputs_are_kept_as_they_were_written() {
    let Some(scratch) = Scratch::new("outputs").await else { return };
    let mut facts = returning();
    let history = held(&scratch, &facts).await;
    let at = facts.last().unwrap().at() + 10;
    let read = async |positions: &[i32]| {
        let read = history.outputs(1, positions).await.unwrap().into_iter();
        read.map(|kept| (kept.position, kept.outputs_json.unwrap())).collect::<Vec<_>>()
    };
    let late = serde_json::to_string(&[inline("zero", json!({"a\0": "b\0", "n": 0.1})), stored("rows")]).unwrap();
    assert!(late.contains(r#"{"a\u0000":"b\u0000","n":0.1}"#), "{late}");
    // In the order asked for, and without the tasks that did not succeed.
    assert_eq!(read(&[3, 1, 2, 0]).await, [(1, "[]".into()), (0, late.clone())]);
    assert_eq!(read(&[0]).await, [(0, late)]);
    assert_eq!(read(&[]).await, []);
    assert!(history.outputs(2, &[0]).await.unwrap().is_empty(), "another run");

    // What the outputs belong to is told once the run has ended.
    let (reach, pinned) = history.pinned(1).await.unwrap();
    assert_eq!((reach.seq, pinned), (facts.len() as i64, None));
    facts = vec![Fact::RunFinished { at, run: 1, end: RunEnd::Failed }];
    scratch.projector(0).await.apply(&facts).await.unwrap();
    let Pinned { params_json, graph_json } = history.pinned(1).await.unwrap().1.unwrap();
    assert_eq!(serde_json::from_str::<Json>(&params_json).unwrap(), json!({"x": "a\0b"}));
    let expected = flow("1", &["late", "nothing", "fails", "skipped"]);
    assert_eq!(serde_json::from_str::<Flow>(&graph_json).unwrap(), expected);
    scratch.drop().await;
}

#[tokio::test]
async fn outputs_beyond_the_most_are_told_of_and_not_read() {
    let Some(scratch) = Scratch::new("outputs_most").await else { return };
    let history = held(&scratch, &returning()).await;
    // Three tasks that take just as much as is read, and one byte more.
    let sql = "update history.task set outputs_json = repeat('x', $1::integer + (position = 2)::integer)
               where position < 3";
    sqlx::query(sql).bind(MOST_OUTPUT_BYTES / 2).execute(&scratch.pool).await.unwrap();
    let read = async |positions: &[i32]| -> Vec<(i32, bool)> {
        let read: Vec<PastOutputs> = history.outputs(1, positions).await.unwrap();
        read.iter().map(|kept| (kept.position, kept.outputs_json.is_some())).collect()
    };
    assert_eq!(read(&[1, 0, 2]).await, [(1, true), (0, true), (2, false)]);
    assert_eq!(read(&[2, 1, 0]).await, [(2, true), (1, false), (0, false)]);
    scratch.drop().await;
}

/// The cursor lets no fact in twice. Should it be set back by hand, the tasks' rows come out the same, and so they do
/// when history is dropped and built again from the journal.
#[tokio::test]
async fn outputs_are_the_same_after_a_fact_applied_twice_and_after_a_rebuild() {
    let Some(scratch) = Scratch::new("outputs_again").await else { return };
    let facts = returning();
    let success = 1 + facts.iter().position(|fact| matches!(fact, Fact::TaskSucceeded { .. })).unwrap();
    let mut projector = scratch.projector(0).await;
    projector.apply(&facts[..success - 1]).await.unwrap();
    sqlx::raw_sql("create table before as select * from history.projected").execute(&scratch.pool).await.unwrap();
    drop(projector);
    scratch.projector(0).await.apply(&facts[success - 1..success]).await.unwrap();
    let once = scratch.dump(0).await;
    assert!(once.iter().any(|row| row.contains("s3://b/rows")), "{once:?}");
    let sql = "update history.projected p set seq = b.seq, time_ms = b.time_ms from before b";
    sqlx::raw_sql(sql).execute(&scratch.pool).await.unwrap();
    scratch.projector(0).await.apply(&facts[success - 1..success]).await.unwrap();
    let twice = scratch.dump(0).await;
    let tasks = |dump: &[String]| dump.iter().filter(|row| row.starts_with("task")).cloned().collect::<Vec<_>>();
    assert_eq!(tasks(&twice), tasks(&once));
    // No fact follows a task's success. If one did, the outputs would stay.
    let after = Fact::TaskCancelling { at: 1000, run: 1, task: 0 };
    let recorded = async || {
        let sql = "select outputs_json from history.task where run = 1 and position = 0";
        sqlx::query_scalar::<_, Option<String>>(sql).fetch_one(&scratch.pool).await.unwrap()
    };
    let before = recorded().await;
    scratch.projector(0).await.apply(&[after]).await.unwrap();
    assert!(before.is_some() && recorded().await == before);
    sqlx::raw_sql(sql).execute(&scratch.pool).await.unwrap();
    scratch.projector(0).await.apply(&facts[success - 1..success]).await.unwrap();

    project(&mut scratch.projector(0).await, &facts[success..], 1).await;
    let whole = tasks(&scratch.dump(0).await);
    sqlx::raw_sql("drop schema history cascade").execute(&scratch.pool).await.unwrap();
    project(&mut scratch.projector(0).await, &facts, 1000).await;
    assert_eq!(tasks(&scratch.dump(0).await), whole);
    scratch.drop().await;
}

/// The migration is taken back over rows that are there, which leaves what a server of before it did.
#[tokio::test]
async fn a_history_of_before_outputs_is_brought_up_to_date_and_reads_as_not_recorded() {
    let Some(scratch) = Scratch::new("outputs_before").await else { return };
    let facts = returning();
    let done = 1 + facts.iter().rposition(|fact| matches!(fact, Fact::TaskSucceeded { .. })).unwrap();
    project(&mut scratch.projector(0).await, &facts[..done], 1000).await;
    let sql = "alter table history.task drop column outputs_json;
               delete from history._sqlx_migrations where version = 2;";
    sqlx::raw_sql(sql).execute(&scratch.pool).await.unwrap();

    // A dump of the database holds the table. The migration gives up soon, so that reads do not queue behind it, leaves
    // nothing behind, and goes through at a later try.
    let mut dump = scratch.pool.begin().await.unwrap();
    sqlx::raw_sql("lock table history.task in access share mode").execute(&mut *dump).await.unwrap();
    let (blocked, start) = (History::new(&scratch.url, 0).unwrap(), Instant::now());
    let tried = tokio::time::timeout(Duration::from_secs(20), blocked.projector()).await;
    let refused = tried.expect("it queues for as long as the dump lasts").unwrap_err();
    assert!(refused.to_string().contains("lock timeout"), "{refused}");
    assert!(start.elapsed() < Duration::from_secs(10), "{:?}", start.elapsed());
    dump.rollback().await.unwrap();

    let mut projector = scratch.projector(0).await;
    assert_eq!(projector.cursor(), done as i64, "it goes on where the older server stopped");
    projector.apply(&facts[done..]).await.unwrap();
    let end = Fact::RunFinished { at: 1000, run: 1, end: RunEnd::Failed };
    projector.apply(&[end]).await.unwrap();
    let history = History::new(&scratch.url, 0).unwrap();
    assert!(history.outputs(1, &[0, 1, 2, 3]).await.unwrap().is_empty(), "nothing is recorded of them");
    let states: Vec<String> = history.past(1).await.unwrap().1.unwrap().tasks.into_iter().map(|t| t.state).collect();
    assert_eq!(states, ["succeeded", "succeeded", "failed", "upstream_failed"]);
    // And from now on it is.
    let mut later = Script::default();
    later.registered(flow("1", &["a"])).created(2, "1").started(2).begun(2, 0, 1).returned(2, 0, 1, &[stored("x")]);
    let later: Vec<Fact> = later.facts[1..].to_vec();
    projector.apply(&later).await.unwrap();
    assert_eq!(history.outputs(2, &[0]).await.unwrap().len(), 1);
    scratch.drop().await;
}

/// As a server of a newer build leaves it: a later change is there, which only adds, and is recorded.
#[tokio::test]
async fn an_older_projector_tolerates_a_later_history_change() {
    let Some(scratch) = Scratch::new("later_change").await else { return };
    let facts = scripted();
    project(&mut scratch.projector(0).await, &facts[..5], 1000).await;
    let sql = "create table history.later (n integer);
               alter table history.run add column later text;
               insert into history._sqlx_migrations (version, description, success, checksum, execution_time)
               values (9999, 'later', true, 'x', 0)";
    sqlx::raw_sql(sql).execute(&scratch.pool).await.unwrap();
    let mut projector = scratch.projector(0).await;
    assert_eq!(projector.cursor(), 5, "it goes on where history was");
    projector.apply(&facts[5..]).await.unwrap();
    assert_eq!(projector.cursor(), facts.len() as i64);
    drop(projector);
    scratch.drop().await;
}

/// The pages are read as before the column was there: what they cost was measured without it. The table is put behind a
/// view on which reading the column is an error.
#[tokio::test]
async fn no_page_reads_the_outputs() {
    let Some(scratch) = Scratch::new("outputs_unread").await else { return };
    let mut script = Script::default();
    script.registered(flow("1", &["a", "b"])).created(1, "1").started(1).begun(1, 0, 1);
    script.returned(1, 0, 1, &[stored("rows")]).begun(1, 1, 1).failed(1, 1, Cause::User, false, None);
    script.finished(1, RunEnd::Failed);
    let history = held(&scratch, &script.facts).await;
    let sql = "alter table history.task rename to kept;
               create function history.was_read(outputs text) returns text language plpgsql stable
                   as $$ begin raise exception 'the outputs were read'; end $$;
               create view history.task as
                   select shard, run, position, id, state, attempts, user_failures, infra_failures, ready_at_ms,
                          ended_at_ms, history.was_read(outputs_json) as outputs_json
                   from history.kept;";
    sqlx::raw_sql(sql).execute(&scratch.pool).await.unwrap();
    let refused = history.outputs(1, &[0]).await.unwrap_err();
    assert!(refused.to_string().contains("the outputs were read"), "the view does not tell: {refused}");
    let (_, listed) = history.ended(&all()).await.unwrap();
    assert_eq!(listed[0].failed.as_ref().map(|failed| failed.id.as_str()), Some("b"));
    assert_eq!(history.recent(None, 10, 0).await.unwrap().1, listed);
    assert_eq!(history.past(1).await.unwrap().1.unwrap().tasks.len(), 2);
    assert!(history.pinned(1).await.unwrap().1.is_some());
    scratch.drop().await;
}

#[tokio::test]
async fn what_a_run_has_more_than_the_most_is_counted() {
    let Some(scratch) = Scratch::new("most").await else { return };
    let mut script = Script::default();
    script.registered(flow("1", &["a", "b", "c"])).created(1, "1").started(1);
    // Two tasks whose only attempts are the oldest of all, and one with all the others.
    script.begun(1, 0, 1).succeeded(1, 0, 1).begun(1, 1, 1).succeeded(1, 1, 1);
    let last = MOST_ATTEMPTS as u32 + 48;
    for attempt in 1..=last {
        script.begun(1, 2, attempt).failed(1, 2, Cause::User, attempt < last, None);
    }
    script.finished(1, RunEnd::Failed);
    let history = held(&scratch, &script.facts).await;
    let past = history.past(1).await.unwrap().1.unwrap();
    assert_eq!((past.attempts.len() as i64, past.attempts_left_out), (MOST_ATTEMPTS, 50));
    let kept: Vec<(i32, i64)> = past.attempts.iter().map(|attempt| (attempt.position, attempt.number)).collect();
    let expected: Vec<(i32, i64)> =
        [(0, 1), (1, 1)].into_iter().chain((51..=i64::from(last)).map(|number| (2, number))).collect();
    assert_eq!(kept, expected);
    scratch.drop().await;
}

#[tokio::test]
async fn the_reach_tells_seq_time_and_gaps() {
    let Some(scratch) = Scratch::new("reach").await else { return };
    let mut script = Script::default();
    script.registered(flow("0", &[])).created(1, "0").started(1);
    let mut projector = scratch.projector(0).await;
    let history = History::new(&scratch.url, 0).unwrap();
    let reach = async || history.ended(&all()).await.unwrap().0;
    assert_eq!(reach().await, Reach::default());

    projector.apply(&script.facts).await.unwrap();
    assert_eq!(reach().await, Reach { seq: 3, time: 30, gaps: vec![] });
    projector.skip_to(10, 100, &[], false).await.unwrap();
    let first = Gap { from: Some(30), to: 100 };
    // The time is of the last fact read, not of the ones that are gone.
    assert_eq!(reach().await, Reach { seq: 9, time: 30, gaps: vec![first.clone()] });
    projector.apply(&[Fact::LimitSet { at: 100, name: "l".into(), capacity: 1 }]).await.unwrap();
    projector.skip_to(20, 200, &[], false).await.unwrap();
    let both = Reach { seq: 19, time: 100, gaps: vec![first, Gap { from: Some(100), to: 200 }] };
    assert_eq!(reach().await, both);
    assert_eq!(history.past(1).await.unwrap().0, both);

    // Nothing was read before the first gap of another.
    scratch.projector(1).await.skip_to(5, 50, &[], false).await.unwrap();
    let (reach, _) = History::new(&scratch.url, 1).unwrap().ended(&all()).await.unwrap();
    assert_eq!(reach, Reach { seq: 4, time: 0, gaps: vec![Gap { from: None, to: 50 }] });
    scratch.drop().await;
}

/// Until some session waits for a lock on the table of runs.
async fn waits_for_the_runs(pool: &PgPool) {
    let sql = "select exists (select from pg_locks l join pg_database d on d.oid = l.database
               where d.datname = current_database() and l.relation = 'history.run'::regclass and not l.granted)";
    let since = Instant::now();
    while !sqlx::query_scalar::<_, bool>(sql).fetch_one(pool).await.unwrap() {
        assert!(since.elapsed() < Duration::from_secs(60), "nobody waited");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

#[tokio::test]
async fn a_read_is_of_one_moment() {
    let Some(scratch) = Scratch::new("moment").await else { return };
    let mut script = Script::default();
    script.registered(flow("0", &[])).created(1, "0").started(1).finished(1, RunEnd::Succeeded);
    let history = held(&scratch, &script.facts).await;
    let mut lock = scratch.pool.begin().await.unwrap();
    sqlx::raw_sql("lock table history.run in access exclusive mode").execute(&mut *lock).await.unwrap();
    // The read has seen how far history got, and waits for the runs while both change.
    let read = tokio::spawn(async move { history.ended(&all()).await });
    waits_for_the_runs(&scratch.pool).await;
    let sql = "update history.projected set seq = 99;
               update history.run set key = 'later';";
    sqlx::raw_sql(sql).execute(&mut *lock).await.unwrap();
    lock.commit().await.unwrap();
    let (reach, runs) = read.await.unwrap().unwrap();
    assert_eq!((reach.seq, &*runs[0].key), (4, "k1"));
    scratch.drop().await;
}

/// A statement of a read that takes too long is given up; the projector, and its migrations, take as long as they take.
#[tokio::test]
async fn only_the_reads_give_up() {
    let Some(scratch) = Scratch::new("timeout").await else { return };
    let mut script = Script::default();
    script.registered(flow("0", &[])).created(1, "0");
    let mut projector = scratch.projector(0).await;
    let history = History::new(&scratch.url, 0).unwrap();
    let mut lock = scratch.pool.begin().await.unwrap();
    sqlx::raw_sql("lock table history.run in access exclusive mode").execute(&mut *lock).await.unwrap();
    let facts = script.facts.clone();
    let write = tokio::spawn(async move { projector.apply(&facts).await });
    waits_for_the_runs(&scratch.pool).await;

    let since = Instant::now();
    // The bound only ends a read that would wait for ever.
    let read = tokio::time::timeout(Duration::from_secs(60), history.ended(&all())).await.expect("never gave up");
    let waited = since.elapsed();
    let Err(StoreError::Database(sqlx::Error::Database(error))) = read else { panic!("{read:?}") };
    assert_eq!(error.code().as_deref(), Some("57014"), "{error}"); // cancelled for its statement's time
    assert!(waited >= Duration::from_secs(3), "{waited:?}");
    assert!(!write.is_finished(), "the projector waits on");
    lock.rollback().await.unwrap();
    write.await.unwrap().unwrap();

    // Nor does a read wait long for a database that takes a connection and says nothing.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("postgres://postgres@{}/d?sslmode=disable", silent.local_addr().unwrap());
    let since = Instant::now();
    let read = History::new(&url, 0).unwrap().past(1).await;
    assert!(matches!(read, Err(StoreError::Database(sqlx::Error::PoolTimedOut))), "{read:?}");
    assert!(since.elapsed() >= Duration::from_secs(2), "{:?}", since.elapsed());
    scratch.drop().await;
}

/// A `History` may end up in a log line or in the `Debug` of whatever holds it.
#[tokio::test]
async fn what_is_printed_of_it_has_no_password() {
    let history = History::new("postgres://someone:not-for-logs@db.test/d", 0).unwrap();
    let printed = format!("{history:?}");
    assert!(!printed.contains("not-for-logs"), "{printed}");
}

/// Where no projector has ever run there are no tables: that is not an empty history, which would answer.
#[tokio::test]
async fn a_read_where_no_projector_ever_ran_is_an_error() {
    let Some(scratch) = Scratch::new("no_schema").await else { return };
    let history = History::new(&scratch.url, 0).unwrap();
    for read in [history.ended(&all()).await.map(drop), history.past(1).await.map(drop)] {
        let Err(StoreError::Database(sqlx::Error::Database(error))) = read else { panic!("{read:?}") };
        assert_eq!(error.code().as_deref(), Some("42P01"), "{error}"); // there is no such table
    }
    scratch.drop().await;
}

/// The plan of one question, and of its scan of this index: the node above it and its condition.
async fn scan(history: &History, wanted: Wanted<'_>, index: &str) -> (String, String) {
    let plan = history.plan(&wanted).await.unwrap();
    let text = plan.join("\n");
    // What was not asked for is not in the plan at all.
    assert!(!text.contains("IS NULL"), "{text}");
    let at = plan.iter().position(|line| line.contains(&format!("using {index} on run")));
    assert!(at.is_some(), "{index} is not used:\n{text}");
    let at = at.unwrap();
    let above = plan[..at].iter().rfind(|line| line.contains("->")).unwrap();
    (above.clone(), plan[at + 1].clone())
}

#[tokio::test]
async fn each_question_uses_its_index() {
    let Some(scratch) = Scratch::new("index").await else { return };
    drop(scratch.projector(0).await); // the schema
    let sql = "insert into history.run (shard, run, flow, version, key, generation, trigger, params_json,
                                        created_at_ms, started_at_ms, ended_at_ms, state, tasks, tasks_done)
               select 0, n, 'flow-' || (n % 20), '1', 'key-' || lpad(n::text, 8, '0'), 1, 'manual', '{}', n, n, n,
                      case when n % 20 = 0 then 'failed' when n % 50 = 1 then 'cancelled' else 'succeeded' end, 3, 3
               from generate_series(1, 20000) n;
               analyze history.run;";
    sqlx::raw_sql(sql).execute(&scratch.pool).await.unwrap();
    let history = History::new(&scratch.url, 0).unwrap();
    let page = Wanted { most: 51, ..Wanted::default() };
    let before = Some((10_000, 10_000));

    // By end: the index gives each state's runs in order, so nothing sorts them before the page is full.
    for (what, wanted, index, condition) in [
        ("any flow", page, "run_by_end", "state = e.state"),
        ("any flow, before", Wanted { before, ..page }, "run_by_end", "ROW(ended_at_ms, run) <"),
        ("one flow", Wanted { flow: Some("flow-3"), ..page }, "run_of_flow", "flow = 'flow-3'"),
        ("one flow, before", Wanted { flow: Some("flow-3"), before, ..page }, "run_of_flow", "ROW(ended_at_ms, run) <"),
    ] {
        let (above, found) = scan(&history, wanted, index).await;
        assert!(above.contains("Limit"), "{what}: {above}");
        assert!(found.contains("Index Cond") && found.contains(condition), "{what}: {found}");
    }
    // A start that many runs have is read by end as well, and decided in the index: a run whose key does not match is
    // not fetched.
    for (what, wanted, index) in [
        ("a broad start", Wanted { key_start: Some("key-"), ..page }, "run_by_end"),
        ("a broad start of a flow", Wanted { key_start: Some("key-"), flow: Some("flow-3"), ..page }, "run_of_flow"),
    ] {
        let (above, found) = scan(&history, wanted, index).await;
        assert!(above.contains("Limit"), "{what}: {above}");
        assert!(found.contains("Index Cond") && found.contains("(key >= 'key-'"), "{what}: {found}");
    }
    // By a key's start that few runs have: a range of the keys, sorted after.
    let (_, found) = scan(&history, Wanted { key_start: Some("key-000012"), ..page }, "run_by_key").await;
    assert!(found.contains("Index Cond") && found.contains("(key >= 'key-000012'"), "a key's start: {found}");
    // The count of the failed runs since a moment: what it asks for is all in the index's condition, so no run of
    // another end, of another flow or from before the moment is read.
    for (flow, index, of_flow) in [(None, "run_by_end", ""), (Some("flow-0"), "run_of_flow", "flow = 'flow-0'")] {
        let plan = history.count_plan(flow, 19_000).await.unwrap();
        let text = plan.join("\n");
        let at = plan.iter().position(|line| line.contains(index) && line.contains("Index"));
        let at = at.unwrap_or_else(|| panic!("{index} is not used:\n{text}"));
        let found = &plan[at + 1];
        let asked = ["Index Cond", "state = 'failed'", "ended_at_ms >= '19000'", of_flow];
        assert!(asked.iter().all(|part| found.contains(part)), "{text}");
    }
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
        leader.keep_partitions().await.unwrap();
        let lease = Duration::from_secs(10);
        let held = leader.take_over(&holder, "a:1", lease).await.unwrap().unwrap();
        let fact = NewFact { at: held.now, kind: "test", payload: b"" };
        leader.append(held.epoch, 0, &[fact, fact], &[], &[], lease).await.unwrap();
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

/// Fact number `step` of run `run`, of three tasks: 15 facts of a run that succeeds or fails, and 11 of one that is
/// cancelled while its first task runs. Of each flow's runs one in twenty fails and one in fifty is cancelled. Keys are
/// in the order of the runs, and those of failed runs have a start of their own, so that one can be asked for whose
/// runs all have one end.
fn step_of(run: RunId, step: u16, at: Ms) -> Option<Fact> {
    // The run's flow is `run % 20`, so this is its number among that flow's runs.
    let nth = run / 20;
    let (failed, cancelled) = (nth % 20 == 0, nth % 50 == 1);
    let token = |task| Token { run, task, attempt: 1, nonce: 7 };
    Some(match (step, cancelled) {
        (0, _) => Fact::RunCreated {
            at,
            run,
            flow: format!("flow-{:02}", run % 20),
            version: "1".into(),
            key: format!("{}-{run:07}", if failed { "kf" } else { "k" }),
            partition: None,
            generation: 1,
            params: json!({"day": "2026-01-01"}),
            trigger: Trigger::Manual,
        },
        (1, _) => Fact::RunStarted { at, run },
        (5, true) => Fact::RunCancelling { at, run },
        (6, true) => Fact::TaskCancelling { at, run, task: 0 },
        (7..=9, true) => Fact::TaskCancelled { at, run, task: step - 7 },
        (10, true) => Fact::RunFinished { at, run, end: RunEnd::Cancelled },
        (11.., true) => return None,
        (13, false) if failed => {
            let (cause, reason) = (Cause::User, Some("the task raised an error".into()));
            Fact::TaskFailed { at, run, task: 2, cause, retry_at: None, reason }
        }
        (2..=13, _) => {
            let task = (step - 2) / 4;
            match (step - 2) % 4 {
                0 => Fact::TaskReady { at, run, task },
                1 => Fact::TaskAssigned { at, token: token(task), agent: format!("agent-{}", run % 16) },
                2 => Fact::TaskRunning { at, run, task },
                _ => Fact::TaskSucceeded { at, token: token(task), outputs: Vec::new() },
            }
        }
        (14, false) => {
            let end = if failed { RunEnd::Failed } else { RunEnd::Succeeded };
            Fact::RunFinished { at, run, end }
        }
        _ => return None,
    })
}

/// A journal made up as it is projected: 100 runs at a time are under way, their facts taking turns.
#[derive(Default)]
struct Journal {
    waiting: Vec<Fact>,
    at: Ms,
    runs: RunId,
    facts: i64,
    applying: Duration,
}

impl Journal {
    /// With the twenty flows registered.
    fn of_flows() -> Self {
        let mut journal = Self::default();
        for n in 0..20 {
            let flow = flow_of(&format!("flow-{n:02}"), "1", &["a", "b", "c"]);
            journal.add(|at| Some(Fact::FlowRegistered { at, flow }));
        }
        journal.add(|at| Some(Fact::FeatureEnabled { at, feature: Feature::FailureCause }));
        journal
    }

    /// The facts of these runs, which are under way together and take turns.
    fn make(&mut self, runs: std::ops::RangeInclusive<RunId>) {
        for step in 0..15 {
            for run in runs.clone() {
                self.add(|at| step_of(run, step, at));
            }
        }
        self.runs = *runs.end();
    }

    fn add(&mut self, fact: impl FnOnce(Ms) -> Option<Fact>) {
        if let Some(fact) = fact(self.at + 1) {
            self.at += 1;
            self.waiting.push(fact);
        }
    }

    /// Projects up to the run `last`, in pages of 1,000 facts, and tells how fast. Only `apply` is timed.
    async fn project(&mut self, projector: &mut Projector, last: RunId) {
        let (mut facts, mut applying, since) = (self.facts, self.applying, Instant::now());
        let from = self.runs;
        while self.runs < last {
            self.make(self.runs + 1..=(self.runs + 100).min(last));
            let full = if self.runs == last { 1 } else { 1000 };
            while self.waiting.len() >= full {
                let page: Vec<Fact> = self.waiting.drain(..self.waiting.len().min(1000)).collect();
                let began = Instant::now();
                projector.apply(&page).await.unwrap();
                self.applying += began.elapsed();
                self.facts += page.len() as i64;
            }
        }
        (facts, applying) = (self.facts - facts, self.applying - applying);
        println!(
            "runs {} to {last}: {facts} facts in {:.1} s of apply ({:.1} s with their making): {:.0} facts per second",
            from + 1,
            applying.as_secs_f64(),
            since.elapsed().as_secs_f64(),
            facts as f64 / applying.as_secs_f64()
        );
    }
}

/// Twenty answers to one question, the slowest and the median of them.
async fn twenty<T>(what: &str, mut ask: impl AsyncFnMut(RunId) -> Result<T, StoreError>, rows: impl Fn(&T) -> usize) {
    let (mut times, mut found, mut errors) = (Vec::new(), 0, Vec::new());
    for n in 0..20 {
        let began = Instant::now();
        let answer = ask(n).await;
        times.push(began.elapsed());
        match answer {
            Ok(answer) => found = rows(&answer),
            Err(error) => errors.push(error.to_string()),
        }
    }
    times.sort();
    let ms = |time: Duration| time.as_secs_f64() * 1000.0;
    let (slowest, median) = (ms(times[19]), ms((times[9] + times[10]) / 2));
    println!("  {what}: slowest {slowest:.2} ms, median {median:.2} ms, {found} rows, {} errors", errors.len());
    if let Some(error) = errors.first() {
        println!("    the first error: {error}");
    }
}

async fn answers(scratch: &Scratch, runs: RunId) {
    sqlx::raw_sql("analyze history.run, history.task, history.attempt").execute(&scratch.pool).await.unwrap();
    let history = History::new(&scratch.url, 0).unwrap();
    let sql = "select ended_at_ms from history.run where run = $1";
    let middle: i64 = sqlx::query_scalar(sql).bind(runs / 2).fetch_one(&scratch.pool).await.unwrap();
    let page = Wanted { most: 51, ..Wanted::default() };
    let flow = Wanted { flow: Some("flow-07"), ..page };
    let key = |start| Wanted { key_start: Some(start), ..page };
    let before = Some((middle, runs / 2));
    history.ended(&page).await.unwrap(); // connects, which no answer below has to
    println!("over {runs} runs, after analyze, a page of 51:");
    for (what, wanted) in [
        ("any flow, every end", page),
        ("any flow, failed", Wanted { ends: &[RunEnd::Failed], ..page }),
        ("one flow of twenty, every end", flow),
        ("one flow, failed", Wanted { ends: &[RunEnd::Failed], ..flow }),
        ("any flow, before the middle of history", Wanted { before, ..page }),
        ("one flow, before the middle of history", Wanted { before, ..flow }),
        ("a key's start that one run has", key("k-0012345")),
        ("a key's start that 100 runs have", key("k-00123")),
        ("a key's start that 9,500 old runs have", key("k-001")),
        ("a key's start that 95,000 old runs have", key("k-00")),
        ("a key's start that every run has", key("k")),
        ("a key's start that no run has", key("z")),
        ("one flow and a key's start that 9,500 old runs have", Wanted { flow: Some("flow-07"), ..key("k-001") }),
        ("one flow and a key's start that 95,000 old runs have", Wanted { flow: Some("flow-07"), ..key("k-00") }),
        // An end that fewer runs have than a page holds, here none at all: the other two of the three.
        ("a key's start that only failed runs have, every end", key("kf-")),
        ("a key's start that only failed runs have, failed", Wanted { ends: &[RunEnd::Failed], ..key("kf-") }),
        ("one flow and a key's start that only failed runs have", Wanted { flow: Some("flow-07"), ..key("kf-") }),
    ] {
        twenty(what, async |_| history.ended(&wanted).await, |(_, rows)| rows.len()).await;
        for line in history.plan(&wanted).await.unwrap() {
            println!("      | {line}");
        }
    }
    // The latest runs with the failures since a moment. The made-up journal's times are the numbers of its facts, so
    // all of it is within a day, and a day's count is that of all of history. An index alone answers only for pages
    // that are marked as seen by all: how many were, as the `analyze` above found it.
    let sql = "select relallvisible, relpages from pg_class where oid = 'history.run'::regclass";
    let (visible, pages): (i32, i32) = sqlx::query_as(sql).fetch_one(&scratch.pool).await.unwrap();
    println!("  pages of history.run marked all visible: {visible} of {pages}");
    let sql = "select ended_at_ms from history.run where run = $1";
    let tenth: i64 = sqlx::query_scalar(sql).bind(runs - runs / 10).fetch_one(&scratch.pool).await.unwrap();
    for (what, flow, most) in [("any flow, the count alone", None, 0), ("one flow, 50 runs", Some("flow-07"), 50)] {
        for (period, since) in [("all of history", 0), ("the latest tenth", tenth)] {
            let what = format!("recent: {what}, failures of {period}");
            twenty(&what, async |_| history.recent(flow, most, since).await, |(_, rows, _)| rows.len()).await;
            println!("    failures counted: {}", history.recent(flow, most, since).await.unwrap().2);
            for line in history.count_plan(flow, since).await.unwrap() {
                println!("      | {line}");
            }
        }
    }
    // Runs spread over the whole of history, a different one each time: the 5th of a flow's twenty succeeded, the
    // 20th failed.
    let one = async |run| history.past(run).await;
    let rows = |answer: &(Reach, Option<ostro_store::PastRun>)| answer.1.as_ref().map_or(0, |run| run.attempts.len());
    let apart = runs / 400;
    twenty("past, a run that succeeded", async |n| one((n * apart + 5) * 20 + 3).await, rows).await;
    twenty("past, a run that failed", async |n| one((n + 1) * apart * 20).await, rows).await;
}

async fn database_size(scratch: &Scratch) -> i64 {
    let sql = "select pg_database_size(current_database())";
    sqlx::query_scalar(sql).fetch_one(&scratch.pool).await.unwrap()
}

/// Of the disk that holds `/`, in bytes, from a file with the output of `df -k /` that whoever measures keeps fresh:
/// this crate starts no process. None without one.
fn free_disk() -> Option<i64> {
    let text = std::fs::read_to_string(std::env::var_os("OSTRO_HISTORY_COST_DF")?).unwrap();
    Some(text.lines().nth(1).unwrap().split_whitespace().nth(3).unwrap().parse::<i64>().unwrap() * 1024)
}

/// Not a check: prints how fast facts are projected and how long the reads take. It grows to a million runs only if
/// the database is small and the disk is known to be empty enough after the first 200,000.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement: minutes, and gigabytes of disk"]
async fn history_cost() {
    const FIRST: RunId = 200_000;
    const LAST: RunId = 1_000_000;
    let Some(scratch) = Scratch::new("cost").await else { return };
    let sql = "select version() || ', shared_buffers ' || current_setting('shared_buffers')";
    println!("{}", sqlx::query_scalar::<_, String>(sql).fetch_one(&scratch.pool).await.unwrap());
    let mut projector = scratch.projector(0).await;
    // The made-up journal is one a server could have written: its first runs fold.
    let (mut sample, mut state) = (Journal::of_flows(), State::default());
    sample.make(1..=100);
    sample.waiting.iter().for_each(|fact| state.fold(fact).unwrap());

    let mut journal = Journal::of_flows();
    for last in (FIRST / 5..=FIRST).step_by(FIRST as usize / 5) {
        journal.project(&mut projector, last).await;
    }
    let seconds = journal.applying.as_secs_f64();
    let rate = journal.facts as f64 / seconds;
    println!("{FIRST} runs: {} facts in {seconds:.1} s of apply: {rate:.0} facts per second", journal.facts);
    let size = database_size(&scratch).await;
    println!("database: {size} bytes");
    answers(&scratch, FIRST).await;

    let free = free_disk();
    println!("after {FIRST} runs: database {size} bytes, free disk {free:?} bytes");
    if size < 1_000_000_000 && free.is_some_and(|free| free >= 15 << 30) {
        for last in (2 * FIRST..=LAST).step_by(FIRST as usize) {
            journal.project(&mut projector, last).await;
        }
        println!("database: {} bytes", database_size(&scratch).await);
        answers(&scratch, LAST).await;
        println!("free disk at the end: {:?} bytes", free_disk());
    } else {
        println!("{LAST} runs were not measured: that needs a database under 1 GB and 15 GiB free by now");
    }
    scratch.drop().await;
}

/// Not a check: prints how fast old runs are removed in batches of several sizes, and how long the longest transaction
/// takes, which is how long whoever writes history may have to wait for it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement: minutes, and gigabytes of disk"]
async fn removal_cost() {
    const RUNS: i64 = 200_000;
    let Some(scratch) = Scratch::new("removal_cost").await else { return };
    let sql = "select version() || ', shared_buffers ' || current_setting('shared_buffers') || ', synchronous_commit '
                      || current_setting('synchronous_commit') || ', fsync ' || current_setting('fsync')";
    println!("{}", sqlx::query_scalar::<_, String>(sql).fetch_one(&scratch.pool).await.unwrap());
    drop(scratch.projector(0).await);
    let history = History::new(&scratch.url, 0).unwrap();
    // A run a second, of twenty flows of two versions, as one that writes them as they come would have left them. The
    // fifth task of each failed once.
    let fill = "insert into history.flow_version (shard, flow, version, registered_at_ms, task_ids, graph_json)
                select 0, 'flow_' || f, v::text, v, '{extract,clean,join,check,publish}', repeat('x', 4000)
                from generate_series(0, 19) f, generate_series(1, 2) v;
                insert into history.run (shard, run, flow, version, key, generation, trigger, params_json, created_at_ms,
                                         started_at_ms, ended_at_ms, state, tasks, tasks_done)
                select 0, n, 'flow_' || n % 20, (1 + n / 20 % 2)::text, 'scheduled__' || n, 1, 'schedule', '{\"day\": 1}', at,
                       at + 50, at + 60000, case n % 20 when 0 then 'failed' when 1 then 'cancelled' else 'succeeded' end,
                       5, 5
                from (select n, 1700000000000 + n * 1000 as at from generate_series(1, 200000) n) made;
                insert into history.task (shard, run, position, id, state, attempts, user_failures, infra_failures,
                                          ready_at_ms, ended_at_ms, outputs_json)
                select 0, n, p, (array['extract', 'clean', 'join', 'check', 'publish'])[p + 1], 'succeeded', 1 + p / 4,
                       p / 4, 0, null, 1700000000000 + n * 1000 + p * 10000, repeat('o', 200)
                from generate_series(1, 200000) n, generate_series(0, 4) p;
                insert into history.attempt (shard, run, position, number, agent, assigned_at_ms, started_at_ms,
                                             ended_at_ms, outcome, failed_by, reason)
                select 0, n, least(a, 4), 1 + a / 5, 'worker-' || n % 50, 1700000000000, 1700000000100, 1700000009000,
                       case a when 4 then 'failed' else 'succeeded' end, case a when 4 then 'task' end,
                       case a when 4 then 'the source did not answer in time' end
                from generate_series(1, 200000) n, generate_series(0, 5) a";
    for most in [200, 1_000, 4_000, 1_000] {
        sqlx::raw_sql("truncate history.run, history.task, history.attempt, history.flow_version")
            .execute(&scratch.pool)
            .await
            .unwrap();
        sqlx::raw_sql(fill).execute(&scratch.pool).await.unwrap();
        sqlx::raw_sql("vacuum (analyze) history.run, history.task, history.attempt")
            .execute(&scratch.pool)
            .await
            .unwrap();
        sqlx::raw_sql("checkpoint").execute(&scratch.pool).await.unwrap();
        let size = database_size(&scratch).await;
        let start = Instant::now();
        let told = history.old_runs(30).await.unwrap();
        assert_eq!(told.gone, RUNS);
        let counted = start.elapsed();
        let start = Instant::now();
        assert_eq!(history.remove_unused_versions().await.unwrap(), 0);
        let looked = start.elapsed();

        let (mut took, mut gone) = (vec![], 0);
        let all = Instant::now();
        loop {
            let start = Instant::now();
            let removed = history.remove_old_runs(30, most).await.unwrap();
            took.push(start.elapsed());
            gone += removed.gone;
            if !removed.more {
                break;
            }
        }
        let all = all.elapsed().as_secs_f64();
        assert_eq!(gone, RUNS);
        let (first, last) = (took[..10].iter().max().unwrap(), took[took.len() - 10..].iter().max().unwrap());
        println!(
            "{most} at a time: {gone} runs in {all:.1} s, {:.0} runs a second; {} transactions, the longest of the first \
             ten {first:.1?}, of the last ten {last:.1?}",
            gone as f64 / all,
            took.len()
        );
        took.sort_unstable();
        println!(
            "  a transaction: median {:.1?}, 99 of 100 within {:.1?}, the longest {:.1?}",
            took[took.len() / 2],
            took[took.len() * 99 / 100],
            took[took.len() - 1]
        );
        println!("  with all runs there: to count them {counted:.1?}, to look for unused versions {looked:.1?}");
        let after = database_size(&scratch).await;
        println!("  the database had {size} bytes before and {after} after, before any vacuum was waited for");
    }
    scratch.drop().await;
}
