//! Run history: rows for people to look at, derived from the journal's facts. Nothing in it decides anything. One
//! [`Projector`] per shard writes it, a batch of facts and the cursor in one transaction, so that a batch is either
//! in it whole or not at all.
//!
//! The rows follow [`ostro_core::state::State::fold`] and take the journal at its word: what the fold would refuse
//! is not in a journal.

use std::collections::{BTreeMap, BTreeSet};

use ostro_core::fact::{Cause, Fact, Feature, RunEnd, SkipReason, Trigger};
use ostro_core::ir::Flow;
use ostro_core::model::{Ms, RunId};
use sqlx::postgres::{PgConnectOptions, PgConnection, PgPool, PgPoolOptions};
use sqlx::{ConnectOptions, Connection};

use crate::{PLAIN_NAME, StoreError};

/// The first half of the lock's key, the shard being the second. Two integers never meet the one big integer that
/// sqlx locks for the journal's migrations. The number itself means nothing.
const LOCK: i32 = 1_751_741_300;
const READERS: u32 = 4;
/// Named in every session, so it is found whatever the role is called.
pub(crate) const SCHEMA: &str = "history";

/// The read model. Every session has a schema of its own to look in, `history`: the database may be the journal's.
#[derive(Debug, Clone)]
pub struct History {
    pool: PgPool,
    shard: i16,
}

impl History {
    /// Connects to nothing yet, so a database that is away stops no server from starting. Needs a tokio runtime.
    pub fn new(url: &str, shard: i16) -> Result<Self, StoreError> {
        let options: PgConnectOptions = url.parse()?;
        // Custom plans: a filter that was not asked for is null, and only a plan that knows it can use an index.
        let options = options
            .application_name(PLAIN_NAME)
            .options([("search_path", SCHEMA), ("plan_cache_mode", "force_custom_plan")]);
        Ok(Self { pool: PgPoolOptions::new().max_connections(READERS).connect_lazy_with(options), shard })
    }

    /// The right to write, `None` while another session has it. Brings the schema up to date first.
    pub async fn projector(&self) -> Result<Option<Projector>, StoreError> {
        let options = (*self.pool.connect_options()).clone().options([
            // Rows and cursor are lost together, and the journal still has the facts.
            ("synchronous_commit", "off"),
            // As a leader's: Postgres drops the session of a node that vanished, and with it the lock.
            // ponytail: a node that froze but is still there keeps the lock until it wakes, and history waits. Give
            // the lock a lease, as the core's, if that ever takes too long.
            ("tcp_keepalives_idle", "5"),
            ("tcp_keepalives_interval", "1"),
            ("tcp_keepalives_count", "3"),
        ]);
        let mut connection = options.connect().await?;
        let sql = "select pg_try_advisory_lock($1, $2)";
        if !sqlx::query_scalar(sql).bind(LOCK).bind(i32::from(self.shard)).fetch_one(&mut connection).await? {
            return Ok(None);
        }
        // Our lock is enough. With sqlx's own, a leader that migrates its journal in the same database would wait.
        // ponytail: the lock is per shard. Two shards that migrate at once may make one fail, and it tries again.
        let mut migrator = sqlx::migrate!("./history");
        migrator.create_schema(SCHEMA);
        migrator.set_locking(false);
        // Not `run`: its future cannot be spawned with a single connection, which has to be the one with the lock.
        // sqlx has this one public for that reason, but leaves it out of its documentation, so any release may change
        // it. When sqlx is raised: does this still compile, does it still do all that `run` does and no more, and can
        // `run` on `&mut connection` be spawned by now? Then use that.
        migrator.run_direct(None, &mut connection, false).await?;
        sqlx::query("insert into projected (shard) values ($1) on conflict do nothing")
            .bind(self.shard)
            .execute(&mut connection)
            .await?;
        let sql = "select seq from projected where shard = $1";
        let cursor = sqlx::query_scalar(sql).bind(self.shard).fetch_one(&mut connection).await?;
        Ok(Some(Projector { connection, shard: self.shard, cursor }))
    }
}

/// Lives on the one connection that holds the lock: when that goes, so does the right to write.
///
/// After an error, or a call that was not waited for, the outcome of a batch may be unknown: get a new one, whose
/// cursor tells. This one refuses to go on from a cursor that is not the database's.
#[derive(Debug)]
pub struct Projector {
    connection: PgConnection,
    shard: i16,
    /// The seq of the last fact that history has read.
    cursor: i64,
}

impl Projector {
    pub fn cursor(&self) -> i64 {
        self.cursor
    }

    /// The facts right after the cursor, whose seqs follow from it: no caller can leave one out.
    pub async fn apply(&mut self, facts: &[Fact]) -> Result<(), StoreError> {
        let Some(last) = facts.last() else { return Ok(()) };
        let cursor = self.cursor + facts.len() as i64;
        let mut batch = self.connection.begin().await?;
        // The subquery reads the row as it was before this statement: what was known before the first of these facts.
        let sql = "update projected p set seq = $3, time_ms = $4, tells_causes = p.tells_causes or $5, moved_at = now()
                   where p.shard = $1 and p.seq = $2
                   returning (select old.tells_causes from projected old where old.shard = p.shard)";
        let known: Option<bool> = sqlx::query_scalar(sql)
            .bind(self.shard)
            .bind(self.cursor)
            .bind(cursor)
            .bind(last.at())
            .bind(facts.iter().any(tells_causes))
            .fetch_optional(&mut *batch)
            .await?;
        let mut known = known.ok_or(StoreError::Moved(self.cursor))?; // dropping `batch` rolls it back
        for fact in facts {
            if let Fact::FlowRegistered { at, flow } = fact {
                put_version(&mut batch, self.shard, flow, Some(*at)).await?;
            }
        }
        let mut rows = Rows::load(&mut batch, self.shard, facts).await?;
        for fact in facts {
            known |= tells_causes(fact);
            rows.change(fact, known);
        }
        rows.store(&mut batch, self.shard).await?;
        batch.commit().await?;
        self.cursor = cursor;
        Ok(())
    }

    /// The journal's first kept fact is `next`, of time `at`: the ones between it and the cursor are gone. `flows`:
    /// every version known by then. History holds only runs it saw whole, so those that had not ended are deleted,
    /// and later facts of a run it does not hold are passed over.
    pub async fn skip_to(&mut self, next: i64, at: Ms, flows: &[&Flow]) -> Result<(), StoreError> {
        if next <= self.cursor + 1 {
            return Ok(()); // nothing is gone
        }
        let mut batch = self.connection.begin().await?;
        // `time_ms` stays: it is the time up to which history has read.
        let sql = "with moved as (
                       update projected set seq = $3 - 1, moved_at = now() where shard = $1 and seq = $2
                       returning shard, time_ms
                   )
                   insert into gap (shard, from_seq, to_seq, from_ms, to_ms)
                   select shard, $2 + 1, $3 - 1, nullif(time_ms, 0), $4 from moved";
        let done = sqlx::query(sql).bind(self.shard).bind(self.cursor).bind(next).bind(at).execute(&mut *batch).await?;
        if done.rows_affected() == 0 {
            return Err(StoreError::Moved(self.cursor));
        }
        let sql = "with gone as (
                       delete from run where shard = $1 and state in ('queued', 'running', 'cancelling') returning run
                   ), tasks as (
                       delete from task t using gone where t.shard = $1 and t.run = gone.run
                   )
                   delete from attempt a using gone where a.shard = $1 and a.run = gone.run";
        sqlx::query(sql).bind(self.shard).execute(&mut *batch).await?;
        for flow in flows {
            put_version(&mut batch, self.shard, flow, None).await?;
        }
        batch.commit().await?;
        self.cursor = next - 1;
        Ok(())
    }
}

/// From this fact on the journal tells who caused a failure. A reason is written only with the feature, and it is
/// all that shows it when a gap swallowed the fact that enabled it.
fn tells_causes(fact: &Fact) -> bool {
    matches!(
        fact,
        Fact::FeatureEnabled { feature: Feature::FailureCause, .. } | Fact::TaskFailed { reason: Some(_), .. }
    )
}

/// Text that no text column has held on its way here, which Postgres would refuse for a zero character. Names of
/// flows, versions, keys and agents are refused with one before they are journaled.
fn text(raw: &str) -> String {
    raw.replace('\0', "\u{fffd}")
}

/// A version that is there already is the same; at most its time of registration was not known.
// ponytail: a statement for each version, since `unnest` cannot give every row an array of its own. They are few.
async fn put_version(
    batch: &mut PgConnection,
    shard: i16,
    flow: &Flow,
    registered_at: Option<Ms>,
) -> Result<(), StoreError> {
    let graph = serde_json::to_string(flow.ir()).map_err(|error| sqlx::Error::Encode(error.into()))?;
    let sql = "insert into flow_version as v (shard, flow, version, registered_at_ms, task_ids, graph_json)
               values ($1, $2, $3, $4, $5, $6)
               on conflict (shard, flow, version) do update
               set registered_at_ms = excluded.registered_at_ms where excluded.registered_at_ms is not null";
    sqlx::query(sql)
        .bind(shard)
        .bind(flow.id())
        .bind(flow.version())
        .bind(registered_at)
        .bind(flow.tasks().iter().map(|task| text(&task.id)).collect::<Vec<_>>())
        .bind(graph)
        .execute(batch)
        .await?;
    Ok(())
}

#[derive(sqlx::FromRow)]
struct RunRow {
    run: RunId,
    flow: String,
    version: String,
    key: String,
    partition: Option<String>,
    generation: i64,
    trigger: String,
    params_json: String,
    created_at_ms: Ms,
    started_at_ms: Option<Ms>,
    ended_at_ms: Option<Ms>,
    state: String,
    tasks_done: i64,
}

/// A run and a task's position in its version.
type Place = (RunId, i32);

#[derive(sqlx::FromRow)]
struct TaskRow {
    run: RunId,
    position: i32,
    state: String,
    attempts: i64,
    user_failures: i64,
    infra_failures: i64,
    ready_at_ms: Option<Ms>,
    ended_at_ms: Option<Ms>,
}

#[derive(sqlx::FromRow)]
struct AttemptRow {
    run: RunId,
    position: i32,
    number: i64,
    agent: String,
    assigned_at_ms: Ms,
    started_at_ms: Option<Ms>,
    ended_at_ms: Option<Ms>,
    outcome: Option<String>,
    failed_by: Option<String>,
    reason: Option<String>,
}

impl AttemptRow {
    fn end(&mut self, at: Ms, outcome: &str, failed_by: Option<&str>, reason: Option<&str>) {
        self.ended_at_ms = Some(at);
        self.outcome = Some(outcome.to_owned());
        self.failed_by = failed_by.map(str::to_owned);
        self.reason = reason.map(text);
    }
}

/// What one batch touches: the runs, the tasks, and of each task its latest attempt and those the batch adds.
/// A run that is not here is one that history does not hold.
#[derive(Default)]
struct Rows {
    runs: BTreeMap<RunId, RunRow>,
    tasks: BTreeMap<Place, TaskRow>,
    attempts: BTreeMap<(Place, i64), AttemptRow>,
}

impl Rows {
    async fn load(batch: &mut PgConnection, shard: i16, facts: &[Fact]) -> Result<Self, StoreError> {
        let runs: BTreeSet<RunId> = facts.iter().filter_map(|fact| Some(touched(fact)?.0)).collect();
        if runs.is_empty() {
            return Ok(Self::default());
        }
        let places: BTreeSet<Place> =
            facts.iter().filter_map(touched).filter_map(|(run, task)| Some((run, i32::from(task?)))).collect();
        let (of, positions): (Vec<_>, Vec<_>) = places.into_iter().unzip();
        let sql = "select run, flow, version, key, partition, generation::bigint, trigger, params_json, created_at_ms,
                          started_at_ms, ended_at_ms, state, tasks_done
                   from run where shard = $1 and run = any($2)";
        let runs: Vec<RunRow> =
            sqlx::query_as(sql).bind(shard).bind(runs.into_iter().collect::<Vec<_>>()).fetch_all(&mut *batch).await?;
        let sql = "select t.run, t.position, t.state, t.attempts, t.user_failures, t.infra_failures, t.ready_at_ms,
                          t.ended_at_ms
                   from unnest($2::bigint[], $3::integer[]) as p (run, position)
                   join task t on t.shard = $1 and t.run = p.run and t.position = p.position";
        let tasks: Vec<TaskRow> =
            sqlx::query_as(sql).bind(shard).bind(&of).bind(&positions).fetch_all(&mut *batch).await?;
        let sql = "select a.run, a.position, a.number, a.agent, a.assigned_at_ms, a.started_at_ms, a.ended_at_ms,
                          a.outcome, a.failed_by, a.reason
                   from unnest($2::bigint[], $3::integer[]) as p (run, position)
                   join task t on t.shard = $1 and t.run = p.run and t.position = p.position
                   join attempt a on a.shard = $1 and a.run = t.run and a.position = t.position
                                 and a.number = t.attempts";
        let attempts: Vec<AttemptRow> =
            sqlx::query_as(sql).bind(shard).bind(&of).bind(&positions).fetch_all(&mut *batch).await?;
        Ok(Self {
            runs: runs.into_iter().map(|row| (row.run, row)).collect(),
            tasks: tasks.into_iter().map(|row| ((row.run, row.position), row)).collect(),
            attempts: attempts.into_iter().map(|row| (((row.run, row.position), row.number), row)).collect(),
        })
    }

    /// Follows the core's fold of the same fact. `causes`: the journal tells by now who caused a failure.
    fn change(&mut self, fact: &Fact, causes: bool) {
        match fact {
            // Versions have been written already.
            Fact::FlowRegistered { .. }
            | Fact::LimitSet { .. }
            | Fact::FlowActivated { .. }
            | Fact::FlowDeactivated { .. }
            | Fact::Fired { .. }
            | Fact::FeatureEnabled { .. } => {}
            Fact::RunCreated { at, run, flow, version, key, partition, generation, params, trigger } => {
                let trigger = match trigger {
                    Trigger::Schedule => "schedule",
                    Trigger::Manual => "manual",
                };
                let row = RunRow {
                    run: *run,
                    flow: flow.clone(),
                    version: version.clone(),
                    key: key.clone(),
                    partition: partition.clone(),
                    generation: i64::from(*generation),
                    trigger: trigger.to_owned(),
                    params_json: params.to_string(),
                    created_at_ms: *at,
                    started_at_ms: None,
                    ended_at_ms: None,
                    state: "queued".to_owned(),
                    tasks_done: 0,
                };
                self.runs.insert(*run, row);
            }
            Fact::RunStarted { at, run } => {
                if let Some(row) = self.runs.get_mut(run) {
                    row.state = "running".to_owned();
                    row.started_at_ms = Some(*at);
                }
            }
            Fact::RunCancelling { run, .. } => {
                if let Some(row) = self.runs.get_mut(run) {
                    row.state = "cancelling".to_owned();
                }
            }
            Fact::RunFinished { at, run, end } => {
                if let Some(row) = self.runs.get_mut(run) {
                    let end = match end {
                        RunEnd::Succeeded => "succeeded",
                        RunEnd::Failed => "failed",
                        RunEnd::Cancelled => "cancelled",
                    };
                    row.state = end.to_owned();
                    row.ended_at_ms = Some(*at);
                }
            }
            Fact::TaskReady { at, run, task } => {
                if let Some(row) = self.task(*run, *task) {
                    row.state = "ready".to_owned();
                    row.ready_at_ms = Some(*at);
                }
            }
            Fact::TaskAssigned { at, token, agent } => {
                let Some(row) = self.task(token.run, token.task) else { return };
                let number = i64::from(token.attempt);
                row.state = "assigned".to_owned();
                row.attempts = number;
                (row.ready_at_ms, row.ended_at_ms) = (None, None);
                let place = (row.run, row.position);
                let attempt = AttemptRow {
                    run: place.0,
                    position: place.1,
                    number,
                    agent: agent.clone(),
                    assigned_at_ms: *at,
                    started_at_ms: None,
                    ended_at_ms: None,
                    outcome: None,
                    failed_by: None,
                    reason: None,
                };
                self.attempts.insert((place, number), attempt);
            }
            Fact::AssignmentAbandoned { at, run, task } => {
                if let Some(row) = self.task(*run, *task) {
                    row.state = "ready".to_owned();
                    row.ready_at_ms = Some(*at);
                }
                if let Some(attempt) = self.latest(*run, *task) {
                    attempt.end(*at, "abandoned", None, None);
                }
            }
            Fact::TaskRunning { at, run, task } => {
                if let Some(row) = self.task(*run, *task) {
                    row.state = "running".to_owned();
                }
                if let Some(attempt) = self.latest(*run, *task) {
                    attempt.started_at_ms = Some(*at);
                }
            }
            // A late one ends its attempt again, which had counted as lost: it is the task's latest until another is
            // assigned.
            Fact::TaskSucceeded { at, token, .. } => {
                self.done(token.run, token.task, *at, "succeeded");
                if let Some(attempt) = self.latest(token.run, token.task) {
                    attempt.end(*at, "succeeded", None, None);
                }
            }
            Fact::TaskFailed { at, run, task, cause, retry_at, reason } => {
                let by = match cause {
                    Cause::User => "task",
                    Cause::Infra => "platform",
                };
                self.failed(*run, *task, *at, *cause, retry_at.is_some());
                if let Some(attempt) = self.latest(*run, *task) {
                    attempt.end(*at, "failed", causes.then_some(by), reason.as_deref());
                }
            }
            Fact::AttemptSuspected { at, run, task, retry_at } => {
                self.failed(*run, *task, *at, Cause::Infra, retry_at.is_some());
                if let Some(attempt) = self.latest(*run, *task) {
                    attempt.end(*at, "failed", Some("lost"), None);
                }
            }
            Fact::TaskSkipped { at, run, task, reason } => {
                let state = match reason {
                    SkipReason::UpstreamFailed => "upstream_failed",
                    SkipReason::NotTaken => "not_taken",
                };
                self.done(*run, *task, *at, state);
            }
            Fact::TaskCancelling { run, task, .. } => {
                if let Some(row) = self.task(*run, *task) {
                    row.state = "cancelling".to_owned();
                }
            }
            Fact::TaskCancelled { at, run, task } => {
                self.done(*run, *task, *at, "cancelled");
                // One that is over already ended otherwise: the task was waiting for the next.
                if let Some(attempt) = self.latest(*run, *task).filter(|attempt| attempt.outcome.is_none()) {
                    attempt.end(*at, "cancelled", None, None);
                }
            }
        }
    }

    /// The task's row, made now if nothing has happened to it yet. `None` for a run that history does not hold.
    fn task(&mut self, run: RunId, task: u16) -> Option<&mut TaskRow> {
        if !self.runs.contains_key(&run) {
            return None;
        }
        let position = i32::from(task);
        Some(self.tasks.entry((run, position)).or_insert_with(|| TaskRow {
            run,
            position,
            state: "pending".to_owned(),
            attempts: 0,
            user_failures: 0,
            infra_failures: 0,
            ready_at_ms: None,
            ended_at_ms: None,
        }))
    }

    fn latest(&mut self, run: RunId, task: u16) -> Option<&mut AttemptRow> {
        let place = (run, i32::from(task));
        let number = self.tasks.get(&place)?.attempts;
        self.attempts.get_mut(&(place, number))
    }

    /// The task is in a final state. That happens to each only once, which is what makes the count right.
    fn done(&mut self, run: RunId, task: u16, at: Ms, state: &str) {
        let Some(row) = self.task(run, task) else { return };
        row.state = state.to_owned();
        row.ended_at_ms = Some(at);
        row.ready_at_ms = None;
        if let Some(row) = self.runs.get_mut(&run) {
            row.tasks_done += 1;
        }
    }

    fn failed(&mut self, run: RunId, task: u16, at: Ms, cause: Cause, retry: bool) {
        let Some(row) = self.task(run, task) else { return };
        match cause {
            Cause::User => row.user_failures += 1,
            Cause::Infra => row.infra_failures += 1,
        }
        if retry {
            row.state = "retry_wait".to_owned();
            row.ended_at_ms = Some(at);
        } else {
            self.done(run, task, at, "failed");
        }
    }

    /// Runs before tasks, whose ids come from their run's version. A run of a version that is not there is refused by
    /// the database, as a task without an id is.
    async fn store(&self, batch: &mut PgConnection, shard: i16) -> Result<(), StoreError> {
        if self.runs.is_empty() {
            return Ok(());
        }
        let runs = &self.runs;
        let sql = "insert into run (shard, run, flow, version, key, partition, generation, trigger, params_json,
                                    created_at_ms, started_at_ms, ended_at_ms, state, tasks_done, tasks)
                   select $1, r.*, (select cardinality(v.task_ids) from flow_version v
                                    where v.shard = $1 and v.flow = r.flow and v.version = r.version)
                   from unnest($2::bigint[], $3::text[], $4::text[], $5::text[], $6::text[], $7::bigint[], $8::text[],
                               $9::text[], $10::bigint[], $11::bigint[], $12::bigint[], $13::text[], $14::bigint[])
                       as r (run, flow, version, key, partition, generation, trigger, params_json, created_at_ms,
                             started_at_ms, ended_at_ms, state, tasks_done)
                   on conflict (shard, run) do update
                   set started_at_ms = excluded.started_at_ms, ended_at_ms = excluded.ended_at_ms,
                       state = excluded.state, tasks_done = excluded.tasks_done";
        sqlx::query(sql)
            .bind(shard)
            .bind(column(runs, |row| row.run))
            .bind(column(runs, |row| row.flow.as_str()))
            .bind(column(runs, |row| row.version.as_str()))
            .bind(column(runs, |row| row.key.as_str()))
            .bind(column(runs, |row| row.partition.as_deref()))
            .bind(column(runs, |row| row.generation))
            .bind(column(runs, |row| row.trigger.as_str()))
            .bind(column(runs, |row| row.params_json.as_str()))
            .bind(column(runs, |row| row.created_at_ms))
            .bind(column(runs, |row| row.started_at_ms))
            .bind(column(runs, |row| row.ended_at_ms))
            .bind(column(runs, |row| row.state.as_str()))
            .bind(column(runs, |row| row.tasks_done))
            .execute(&mut *batch)
            .await?;
        let tasks = &self.tasks;
        let sql = "insert into task (shard, run, position, state, attempts, user_failures, infra_failures, ready_at_ms,
                                     ended_at_ms, id)
                   select $1, t.*, (select v.task_ids[t.position + 1] from run r join flow_version v
                                    on v.shard = $1 and v.flow = r.flow and v.version = r.version
                                    where r.shard = $1 and r.run = t.run)
                   from unnest($2::bigint[], $3::integer[], $4::text[], $5::bigint[], $6::bigint[], $7::bigint[],
                               $8::bigint[], $9::bigint[])
                       as t (run, position, state, attempts, user_failures, infra_failures, ready_at_ms, ended_at_ms)
                   on conflict (shard, run, position) do update
                   set state = excluded.state, attempts = excluded.attempts, user_failures = excluded.user_failures,
                       infra_failures = excluded.infra_failures, ready_at_ms = excluded.ready_at_ms,
                       ended_at_ms = excluded.ended_at_ms";
        sqlx::query(sql)
            .bind(shard)
            .bind(column(tasks, |row| row.run))
            .bind(column(tasks, |row| row.position))
            .bind(column(tasks, |row| row.state.as_str()))
            .bind(column(tasks, |row| row.attempts))
            .bind(column(tasks, |row| row.user_failures))
            .bind(column(tasks, |row| row.infra_failures))
            .bind(column(tasks, |row| row.ready_at_ms))
            .bind(column(tasks, |row| row.ended_at_ms))
            .execute(&mut *batch)
            .await?;
        let attempts = &self.attempts;
        let sql =
            "insert into attempt (shard, run, position, number, agent, assigned_at_ms, started_at_ms, ended_at_ms,
                                        outcome, failed_by, reason)
                   select $1, a.*
                   from unnest($2::bigint[], $3::integer[], $4::bigint[], $5::text[], $6::bigint[], $7::bigint[],
                               $8::bigint[], $9::text[], $10::text[], $11::text[]) as a
                   on conflict (shard, run, position, number) do update
                   set started_at_ms = excluded.started_at_ms, ended_at_ms = excluded.ended_at_ms,
                       outcome = excluded.outcome, failed_by = excluded.failed_by, reason = excluded.reason";
        sqlx::query(sql)
            .bind(shard)
            .bind(column(attempts, |row| row.run))
            .bind(column(attempts, |row| row.position))
            .bind(column(attempts, |row| row.number))
            .bind(column(attempts, |row| row.agent.as_str()))
            .bind(column(attempts, |row| row.assigned_at_ms))
            .bind(column(attempts, |row| row.started_at_ms))
            .bind(column(attempts, |row| row.ended_at_ms))
            .bind(column(attempts, |row| row.outcome.as_deref()))
            .bind(column(attempts, |row| row.failed_by.as_deref()))
            .bind(column(attempts, |row| row.reason.as_deref()))
            .execute(&mut *batch)
            .await?;
        Ok(())
    }
}

/// One column of the rows, as `unnest` takes them.
fn column<'a, K, R, T>(rows: &'a BTreeMap<K, R>, of: impl Fn(&'a R) -> T) -> Vec<T> {
    rows.values().map(of).collect()
}

/// The run, and the position of the task, that a fact is about.
fn touched(fact: &Fact) -> Option<(RunId, Option<u16>)> {
    match fact {
        Fact::LimitSet { .. }
        | Fact::FlowRegistered { .. }
        | Fact::FlowActivated { .. }
        | Fact::FlowDeactivated { .. }
        | Fact::Fired { .. }
        | Fact::FeatureEnabled { .. } => None,
        Fact::RunCreated { run, .. }
        | Fact::RunStarted { run, .. }
        | Fact::RunCancelling { run, .. }
        | Fact::RunFinished { run, .. } => Some((*run, None)),
        Fact::TaskAssigned { token, .. } | Fact::TaskSucceeded { token, .. } => Some((token.run, Some(token.task))),
        Fact::TaskReady { run, task, .. }
        | Fact::AssignmentAbandoned { run, task, .. }
        | Fact::TaskRunning { run, task, .. }
        | Fact::TaskFailed { run, task, .. }
        | Fact::AttemptSuspected { run, task, .. }
        | Fact::TaskSkipped { run, task, .. }
        | Fact::TaskCancelling { run, task, .. }
        | Fact::TaskCancelled { run, task, .. } => Some((*run, Some(*task))),
    }
}
