//! Run history: rows for people to look at, derived from the journal's facts. Nothing in it decides anything. One
//! [`Projector`] per shard writes it, a batch of facts and the cursor in one transaction, so that a batch is either
//! in it whole or not at all.
//!
//! The rows follow [`ostro_core::state::State::fold`] and take the journal at its word: what the fold would refuse
//! is not in a journal.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ostro_core::fact::{Cause, Fact, Feature, RunEnd, SkipReason, Trigger};
use ostro_core::ir::Flow;
use ostro_core::model::{Ms, RunId};
use sqlx::error::ErrorKind;
use sqlx::postgres::{PgArguments, PgConnectOptions, PgConnection, PgDatabaseError, PgPoolOptions, PgRow, Postgres};
use sqlx::query::QueryAs;
use sqlx::{AssertSqlSafe, ConnectOptions, Connection, FromRow};

use crate::pool::Pool;
use crate::{Database, PLAIN_NAME, StoreError};

/// The first half of the lock's key, the shard being the second. Two integers never meet the one big integer that
/// sqlx locks for the journal's migrations. The number itself means nothing.
const LOCK: i32 = 1_751_741_300;
const READERS: u32 = 4;
/// Named in every session, so it is found whatever the role is called.
pub(crate) const SCHEMA: &str = "history";
/// Of the attempts of one run that are read at once.
pub const MOST_ATTEMPTS: i64 = 10_000;
/// Of outputs that are read at once, in bytes. A task may read from thousands of others, each of which may have
/// returned a megabyte, and the process that holds them also schedules.
pub const MOST_OUTPUT_BYTES: i64 = 16 * 1024 * 1024;

/// One read is one moment: how far history has got is that of the rows that come with it.
const READ: &str = "begin isolation level repeatable read, read only";

/// What a list says of each run of `$of`, the latest end first. The task that failed first is looked up for the rows
/// that are answered with, and no others.
macro_rules! ended_runs {
    ($of:literal) => {
        concat!(
            "select r.run, r.flow, r.key, r.state, r.created_at_ms, r.started_at_ms, r.ended_at_ms, r.tasks,
                    r.tasks_done, f.id, f.attempts, f.agent, f.failed_at_ms, f.failed_by, f.reason
             from (",
            $of,
            ") r
             left join lateral (
                 select t.id, t.attempts, a.agent, t.ended_at_ms as failed_at_ms, a.failed_by, a.reason
                 from task t
                 join attempt a on (a.shard, a.run, a.position, a.number) = (t.shard, t.run, t.position, t.attempts)
                 where r.state = 'failed' and t.shard = $1 and t.run = r.run and t.state = 'failed'
                 order by t.ended_at_ms, t.position
                 limit 1
             ) f on true
             order by r.ended_at_ms desc, r.run desc"
        )
    };
}

/// One text for every filter. What is not asked for is bound as null, which a custom plan folds away, so each kind of
/// question meets its index: `run_by_end`, `run_of_flow` with a flow, `run_by_key` with a key's start that few runs
/// have. A start that many have is read by end instead, and decided in the index, which holds the key too. Each end is
/// read by itself, since an index gives the runs of one state in the order of their ends.
const ENDED: &str = ended_runs!(
    "select p.* from unnest($2::text[]) as e (state)
     cross join lateral (
         select * from run
         where shard = $1 and state = e.state
           and ($3::text is null or flow = $3)
           and ($4::text is null or starts_with(key, $4))
           and ($5::bigint is null or (ended_at_ms, run) < ($5, $6))
         order by ended_at_ms desc, run desc
         limit $7
     ) p
     order by p.ended_at_ms desc, p.run desc
     limit $7"
);
/// The states that are an end.
const ENDS: [&str; 3] = ["succeeded", "failed", "cancelled"];
const ONE_ENDED: &str =
    ended_runs!("select * from run where shard = $1 and run = $2 and state in ('succeeded', 'failed', 'cancelled')");

/// How many runs ended as failed from the moment `$2` on, of the flow `$3` if one is asked for. What is not asked for
/// is folded away, as in [`ENDED`], and all the rest is the condition of `run_by_end`, or of `run_of_flow` with a flow:
/// the count passes over the failures it counts and no other run.
const FAILED_SINCE: &str = "select count(*) from run
    where shard = $1 and state = 'failed' and ended_at_ms >= $2 and ($3::text is null or flow = $3)";

/// What of the runs is old enough to go: they ended more than `$2` days ago by the database's clock, whose `now()` an
/// index can be asked for. A removal and what only tells of one both go by this.
macro_rules! old_runs {
    () => {
        "ended_at_ms < (extract(epoch from now()) * 1000)::bigint - $2::bigint * 86400000"
    };
}

/// The day a run ended, as `2026-12-31`.
macro_rules! end_day {
    ($ms:literal) => {
        concat!("(to_timestamp(", $ms, " / 1000.0) at time zone 'utc')::date::text")
    };
}

/// So many runs go in one transaction at most. Whoever writes history waits for such a transaction: how long is measured
/// in `docs/evidence/cleanup-cost.md`. What the outputs take is not counted, and may make it too long: whoever asks then
/// asks for fewer.
pub const MOST_REMOVED_RUNS: i64 = 1_000;
/// And no more runs than have so many tasks for each run that is asked for: one may have thousands. One always goes.
const REMOVED_TASKS_A_RUN: i64 = 20;

/// What was removed from history, or would be.
#[derive(Debug, Clone, Default, PartialEq, Eq, sqlx::FromRow)]
pub struct OldRuns {
    pub gone: i64,
    /// The next call can remove more.
    pub more: bool,
    /// The day on which the latest of `gone` ended.
    pub up_to: Option<String>,
}

/// Facts that were gone before history read them. `from` is the time of the last fact before them, none if history
/// held nothing, and `to` that of the first after them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Gap {
    pub from: Option<Ms>,
    pub to: Ms,
}

/// How far history has got; `time` 0: nowhere yet.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Reach {
    pub seq: i64,
    pub time: Ms,
    pub gaps: Vec<Gap>,
}

/// Which runs that ended are asked for, the latest end first.
#[derive(Debug, Clone, Copy, Default)]
pub struct Wanted<'a> {
    pub flow: Option<&'a str>,
    /// Empty: all three.
    pub ends: &'a [RunEnd],
    /// Keys that begin with this, with regard to case.
    pub key_start: Option<&'a str>,
    /// Only those that ended before this time, or then and with a lower number than this run.
    pub before: Option<(Ms, RunId)>,
    /// How many at most.
    pub most: i64,
}

/// Who caused an attempt to fail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Blame {
    Task,
    Platform,
    /// Its agent stopped answering.
    Lost,
}

/// The task that failed first of a run that failed, with its latest attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedTask {
    pub id: String,
    pub attempts: i64,
    pub agent: String,
    pub ended_at: Ms,
    /// None: the journal did not tell yet.
    pub by: Option<Blame>,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndedRun {
    pub run: RunId,
    pub flow: String,
    pub key: String,
    pub end: RunEnd,
    pub created_at: Ms,
    /// None: cancelled while queued.
    pub started_at: Option<Ms>,
    pub ended_at: Ms,
    pub tasks: i64,
    pub tasks_done: i64,
    pub failed: Option<FailedTask>,
}

/// How an attempt that is over ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Succeeded,
    Failed,
    Cancelled,
    /// Given to an agent that never took it up.
    Abandoned,
}

/// A task that something happened to. One that is not listed stayed pending.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct PastTask {
    /// In its version of the flow.
    pub position: i32,
    pub state: String,
    pub attempts: i64,
    pub user_failures: i64,
    pub infra_failures: i64,
    pub ended_at: Option<Ms>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PastAttempt {
    pub position: i32,
    pub number: i64,
    pub agent: String,
    pub assigned_at: Ms,
    pub started_at: Option<Ms>,
    pub ended_at: Option<Ms>,
    pub outcome: Option<Outcome>,
    pub failed_by: Option<Blame>,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PastRun {
    pub run: EndedRun,
    pub version: String,
    pub partition: Option<String>,
    pub generation: i32,
    pub trigger: String,
    pub params_json: String,
    /// The version's whole `Ir`.
    pub graph_json: String,
    /// By position.
    pub tasks: Vec<PastTask>,
    /// By position and number.
    pub attempts: Vec<PastAttempt>,
    /// Of a run with more than [`MOST_ATTEMPTS`].
    pub attempts_left_out: i64,
}

/// What a run that ended is pinned to: with it, and with what its tasks returned, one can tell what each was given.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pinned {
    pub params_json: String,
    /// The version's whole `Ir`.
    pub graph_json: String,
}

/// What a task that succeeded returned.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct PastOutputs {
    /// In its version of the flow.
    pub position: i32,
    /// The `Vec<Data>` of its fact. None: it is recorded, but there was no room for it.
    pub outputs_json: Option<String>,
}

/// The read model. Every session has a schema of its own to look in, `history`: the database may be the journal's.
#[derive(Debug, Clone)]
pub struct History {
    /// The reads': the server gives up a statement of theirs after 3 s, and a connection is waited for 2 s. Neither
    /// bounds a whole call, which makes several: the caller sets its own limit.
    pool: Pool,
    shard: i16,
}

impl History {
    /// Connects to nothing yet, so a database that is away stops no server from starting. Needs a tokio runtime.
    pub fn new(url: &str, shard: i16) -> Result<Self, StoreError> {
        let options: PgConnectOptions = url.parse()?;
        // Custom plans: a filter that was not asked for is null, and only a plan that knows it can use an index.
        // The time limit is for a server that froze in a transaction and is still there: Postgres cleans up nothing
        // that is newer than the transaction, in the whole database, which may be the journal's.
        // Nor does sqlx log the statements, or it would warn of each slow one with its whole text.
        let options = options.application_name(PLAIN_NAME).disable_statement_logging().options([
            ("search_path", SCHEMA),
            ("plan_cache_mode", "force_custom_plan"),
            ("idle_in_transaction_session_timeout", "60s"),
            // As a leader's: Postgres drops the sessions of a node that vanished, and with the projector's the lock.
            ("tcp_keepalives_idle", "5"),
            ("tcp_keepalives_interval", "1"),
            ("tcp_keepalives_count", "3"),
        ]);
        let pool = PgPoolOptions::new().max_connections(READERS).acquire_timeout(Duration::from_secs(2));
        Ok(Self { pool: Pool::new(pool, options, Duration::from_secs(3)), shard })
    }

    /// Runs that ended, the latest end first, and how far history had got when they were read.
    pub async fn ended(&self, wanted: &Wanted<'_>) -> Result<(Reach, Vec<EndedRun>), StoreError> {
        let mut session = self.pool.acquire().await?;
        let mut read = session.begin_with(READ).await?;
        let reach = self.reach(&mut read).await?;
        let rows: Vec<EndedRow> = self.asked(sqlx::query_as(ENDED), wanted).fetch_all(&mut *read).await?;
        read.commit().await?;
        Ok((reach, rows.into_iter().map(EndedRow::read).collect::<Result<_, _>>()?))
    }

    /// The latest `most` runs that ended, of one flow or of all, and how many of those failed that ended from `since`
    /// on, however many rows are asked for.
    pub async fn recent(
        &self,
        flow: Option<&str>,
        most: i64,
        since: Ms,
    ) -> Result<(Reach, Vec<EndedRun>, i64), StoreError> {
        let mut session = self.pool.acquire().await?;
        let mut read = session.begin_with(READ).await?;
        let reach = self.reach(&mut read).await?;
        let wanted = Wanted { flow, most, ..Wanted::default() };
        let rows: Vec<EndedRow> = self.asked(sqlx::query_as(ENDED), &wanted).fetch_all(&mut *read).await?;
        let failed = sqlx::query_scalar(FAILED_SINCE).bind(self.shard).bind(since).bind(flow);
        let failed: i64 = failed.fetch_one(&mut *read).await?;
        read.commit().await?;
        Ok((reach, rows.into_iter().map(EndedRow::read).collect::<Result<_, _>>()?, failed))
    }

    /// `None`: history has no such run that ended.
    pub async fn past(&self, run: RunId) -> Result<(Reach, Option<PastRun>), StoreError> {
        let mut session = self.pool.acquire().await?;
        let mut read = session.begin_with(READ).await?;
        let reach = self.reach(&mut read).await?;
        let row: Option<EndedRow> =
            sqlx::query_as(ONE_ENDED).bind(self.shard).bind(run).fetch_optional(&mut *read).await?;
        let Some(row) = row else { return Ok((reach, None)) };
        let sql = "select r.version, r.partition, r.generation, r.trigger, r.params_json, v.graph_json
                   from run r join flow_version v using (shard, flow, version)
                   where r.shard = $1 and r.run = $2";
        type About = (String, Option<String>, i32, String, String, String);
        let (version, partition, generation, trigger, params_json, graph_json): About =
            sqlx::query_as(sql).bind(self.shard).bind(run).fetch_one(&mut *read).await?;
        let sql = "select position, state, attempts, user_failures, infra_failures, ended_at_ms as ended_at
                   from task where shard = $1 and run = $2 order by position";
        let tasks: Vec<PastTask> = sqlx::query_as(sql).bind(self.shard).bind(run).fetch_all(&mut *read).await?;
        // The latest of every task before any other, so that none is shown without how it stands.
        let sql = "select * from (
                       select a.run, a.position, a.number, a.agent, a.assigned_at_ms, a.started_at_ms, a.ended_at_ms,
                              a.outcome, a.failed_by, a.reason
                       from attempt a
                       join task t on (t.shard, t.run, t.position) = (a.shard, a.run, a.position)
                       where a.shard = $1 and a.run = $2
                       order by a.number = t.attempts desc, a.assigned_at_ms desc, a.position, a.number desc
                       limit $3
                   ) kept order by position, number";
        let attempts: Vec<AttemptRow> =
            sqlx::query_as(sql).bind(self.shard).bind(run).bind(MOST_ATTEMPTS).fetch_all(&mut *read).await?;
        read.commit().await?;
        let attempts_left_out = tasks.iter().map(|task| task.attempts).sum::<i64>() - attempts.len() as i64;
        let past = PastRun {
            run: row.read()?,
            version,
            partition,
            generation,
            trigger,
            params_json,
            graph_json,
            tasks,
            attempts: attempts.into_iter().map(AttemptRow::read).collect::<Result<_, _>>()?,
            attempts_left_out,
        };
        Ok((reach, Some(past)))
    }

    /// `None`: history has no such run that ended.
    pub async fn pinned(&self, run: RunId) -> Result<(Reach, Option<Pinned>), StoreError> {
        let mut session = self.pool.acquire().await?;
        let mut read = session.begin_with(READ).await?;
        let reach = self.reach(&mut read).await?;
        let sql = "select r.params_json, v.graph_json
                   from run r join flow_version v using (shard, flow, version)
                   where r.shard = $1 and r.run = $2 and r.state in ('succeeded', 'failed', 'cancelled')";
        let row: Option<(String, String)> =
            sqlx::query_as(sql).bind(self.shard).bind(run).fetch_optional(&mut *read).await?;
        read.commit().await?;
        Ok((reach, row.map(|(params_json, graph_json)| Pinned { params_json, graph_json })))
    }

    /// The attempts that the task at this position of a run had: 0 for one of which history has no row, as nothing
    /// happened to it.
    pub async fn attempts(&self, run: RunId, position: i32) -> Result<i64, StoreError> {
        let sql = "select attempts from task where shard = $1 and run = $2 and position = $3";
        let asked = sqlx::query_scalar(sql).bind(self.shard).bind(run).bind(position);
        Ok(self.pool.run(async |c| asked.fetch_optional(c).await).await?.unwrap_or(0))
    }

    /// What the tasks at these positions of a run returned, in the order asked for. One that is not in the answer has
    /// nothing recorded. The texts take [`MOST_OUTPUT_BYTES`] together: from the first that does not fit on, they are
    /// left out.
    pub async fn outputs(&self, run: RunId, positions: &[i32]) -> Result<Vec<PastOutputs>, StoreError> {
        let sql = "select t.position,
                          case when sum(octet_length(t.outputs_json)) over (order by p.place) <= $4
                               then t.outputs_json end as outputs_json
                   from unnest($3::integer[]) with ordinality as p (position, place)
                   join task t on t.shard = $1 and t.run = $2 and t.position = p.position
                   where t.outputs_json is not null
                   order by p.place";
        let asked = sqlx::query_as(sql).bind(self.shard).bind(run).bind(positions).bind(MOST_OUTPUT_BYTES);
        Ok(self.pool.run(async |c| asked.fetch_all(c).await).await?)
    }

    /// For the test that each question meets its index: the plan of what [`History::ended`] sends, with the same
    /// values, in a session of the reads.
    #[doc(hidden)]
    pub async fn plan(&self, wanted: &Wanted<'_>) -> Result<Vec<String>, StoreError> {
        let query = sqlx::query_as(AssertSqlSafe(format!("explain (costs off) {ENDED}")));
        let lines: Vec<(String,)> = self.pool.run(async |c| self.asked(query, wanted).fetch_all(c).await).await?;
        Ok(lines.into_iter().map(|line| line.0).collect())
    }

    /// As [`History::plan`], of the count that [`History::recent`] makes.
    #[doc(hidden)]
    pub async fn count_plan(&self, flow: Option<&str>, since: Ms) -> Result<Vec<String>, StoreError> {
        let query = sqlx::query_as(AssertSqlSafe(format!("explain (costs off) {FAILED_SINCE}")));
        let lines: Vec<(String,)> =
            self.pool.run(async |c| query.bind(self.shard).bind(since).bind(flow).fetch_all(c).await).await?;
        Ok(lines.into_iter().map(|line| line.0).collect())
    }

    /// The values of [`ENDED`], in its order.
    fn asked<'q, O>(
        &self,
        query: QueryAs<'q, Postgres, O, PgArguments>,
        wanted: &Wanted<'_>,
    ) -> QueryAs<'q, Postgres, O, PgArguments>
    where
        O: for<'r> FromRow<'r, PgRow>,
    {
        // Each end once, whatever was asked.
        let ends: Vec<&str> = [RunEnd::Succeeded, RunEnd::Failed, RunEnd::Cancelled]
            .into_iter()
            .filter(|end| wanted.ends.is_empty() || wanted.ends.contains(end))
            .map(end_word)
            .collect();
        query
            .bind(self.shard)
            .bind(ends)
            .bind(wanted.flow.map(str::to_owned))
            .bind(wanted.key_start.map(str::to_owned))
            .bind(wanted.before.map(|before| before.0))
            .bind(wanted.before.map(|before| before.1))
            .bind(wanted.most)
    }

    /// Removes runs that ended more than `days` days ago, with their tasks and attempts, the oldest first: at most `most`
    /// of them, in one transaction. [`StoreError::locked`] if whoever writes history kept it from starting, and
    /// [`StoreError::cancelled`] if so many take too long, or [`StoreError::LargeRun`] if it was one.
    pub async fn remove_old_runs(&self, days: i32, most: i64) -> Result<OldRuns, StoreError> {
        let removed = self.pool.run(async |c| self.remove_runs(c, days, most).await).await;
        nothing_there(removed)
    }

    async fn remove_runs(&self, connection: &mut PgConnection, days: i32, most: i64) -> Result<OldRuns, StoreError> {
        let mut batch = connection.begin().await?;
        // All of it within what one statement of this pool may take.
        sqlx::raw_sql("set local statement_timeout = '2s'; set local lock_timeout = '1s'").execute(&mut *batch).await?;
        self.stop_the_writer(&mut batch).await?;
        // One more than may go, to know whether that is all. Each end by itself, as in [`ENDED`].
        let sql = concat!(
            "select p.run, p.tasks, p.flow, ",
            end_day!("p.ended_at_ms"),
            " from unnest($3::text[]) as e (state)
              cross join lateral (
                  select run, tasks, flow, ended_at_ms from run where shard = $1 and state = e.state and ",
            old_runs!(),
            "     order by ended_at_ms, run
                  limit $4
              ) p
              order by p.ended_at_ms, p.run
              limit $4"
        );
        let old = sqlx::query_as(sql).bind(self.shard).bind(days).bind(ENDS).bind(most + 1);
        let old: Vec<(RunId, i64, String, String)> = old.fetch_all(&mut *batch).await?;
        let mut tasks = 0;
        let fits = |(_, more, ..): &&(RunId, i64, String, String)| {
            let first = tasks == 0;
            tasks += more.max(&1);
            first || tasks <= most * REMOVED_TASKS_A_RUN
        };
        let going: Vec<_> = old.iter().take(most as usize).take_while(fits).collect();
        let Some((run, _, flow, up_to)) = going.last() else { return Ok(OldRuns::default()) };
        let runs: Vec<RunId> = going.iter().map(|(run, ..)| *run).collect();
        let sql = "with attempts as (delete from attempt where shard = $1 and run = any($2)),
                        tasks as (delete from task where shard = $1 and run = any($2))
                   delete from run where shard = $1 and run = any($2)";
        let gone = sqlx::query(sql).bind(self.shard).bind(&runs).execute(&mut *batch).await.map_err(StoreError::from);
        gone.map_err(|error| match error {
            error if error.cancelled() && runs.len() == 1 => StoreError::LargeRun { run: *run, flow: flow.clone() },
            error => error,
        })?;
        batch.commit().await?;
        Ok(OldRuns { gone: runs.len() as i64, more: old.len() > runs.len(), up_to: Some(up_to.clone()) })
    }

    /// Whoever writes history begins each batch with this row. With it held no fact can bring back a part of a run that
    /// goes, nor a run come that needs a version that goes. Writers of older builds do the same.
    async fn stop_the_writer(&self, batch: &mut PgConnection) -> Result<(), StoreError> {
        let yugabyte = Database::kind(&mut *batch).await?.yugabyte;
        let sql = "select from projected where shard = $1 for update";
        match sqlx::query(sql).bind(self.shard).execute(batch).await.map_err(StoreError::from) {
            // YugabyteDB does not count `lock_timeout` while it waits for a row, so the statement's own limit ends the
            // wait. Taken for a removal of too many runs, it would have the caller ask for ever fewer.
            Err(error) if yugabyte && error.cancelled() => Err(StoreError::RowHeld),
            held => held.map(drop),
        }
    }

    /// The time of this database, by which a run is old.
    pub async fn time(&self) -> Result<Ms, StoreError> {
        let sql = "select (extract(epoch from now()) * 1000)::bigint";
        Ok(self.pool.run(async |c| sqlx::query_scalar(sql).fetch_one(c).await).await?)
    }

    /// What [`History::remove_old_runs`] would remove if it were called until nothing is left. Only reads.
    pub async fn old_runs(&self, days: i32) -> Result<OldRuns, StoreError> {
        let sql = concat!(
            "select count(*) as gone, false as more, ",
            end_day!("max(ended_at_ms)"),
            " as up_to from run where shard = $1 and state = any($3) and ",
            old_runs!()
        );
        let counted = self.pool.run(async |c| {
            sqlx::query_as(sql).bind(self.shard).bind(days).bind(ENDS).fetch_one(c).await.map_err(StoreError::from)
        });
        nothing_there(counted.await)
    }

    /// Removes the versions of flows that no run of history uses. The newest of each flow stays, as its next run is most
    /// likely of it, and so does one of which nobody knows whether it is.
    // ponytail: it looks at every run once, while history is not written. Past some millions of runs that takes longer
    // than the 2 s it has, and then the versions stay: an index of the runs by version would find them.
    pub async fn remove_unused_versions(&self) -> Result<u64, StoreError> {
        let removed = self.pool.run(async |c| {
            let mut batch = c.begin().await?;
            let limits = "set local statement_timeout = '2s'; set local lock_timeout = '1s'";
            sqlx::raw_sql(limits).execute(&mut *batch).await?;
            self.stop_the_writer(&mut batch).await?;
            let sql = "delete from flow_version v where shard = $1
                       and exists (select from flow_version n where n.shard = $1 and n.flow = v.flow
                                   and n.registered_at_ms > coalesce(v.registered_at_ms, -1))
                       and not exists (select from run r
                                       where r.shard = $1 and r.flow = v.flow and r.version = v.version)";
            let done = sqlx::query(sql).bind(self.shard).execute(&mut *batch).await?;
            batch.commit().await?;
            Ok::<_, StoreError>(done.rows_affected())
        });
        nothing_there(removed.await)
    }

    async fn reach(&self, read: &mut PgConnection) -> Result<Reach, StoreError> {
        let sql = "select seq, time_ms from projected where shard = $1";
        let at: Option<(i64, Ms)> = sqlx::query_as(sql).bind(self.shard).fetch_optional(&mut *read).await?;
        let (seq, time) = at.unwrap_or_default();
        let sql = "select from_ms, to_ms from gap where shard = $1 order by from_seq";
        let gaps: Vec<(Option<Ms>, Ms)> = sqlx::query_as(sql).bind(self.shard).fetch_all(read).await?;
        Ok(Reach { seq, time, gaps: gaps.into_iter().map(|(from, to)| Gap { from, to }).collect() })
    }

    /// The right to write, `None` while another session has it. Brings the schema up to date first.
    pub async fn projector(&self) -> Result<Option<Projector>, StoreError> {
        let options = self.pool.connect_options().options([
            // The reads' time limit is not for migrations and batches. The later setting wins.
            ("statement_timeout", "0"),
            // Rows and cursor are lost together, and the journal still has the facts.
            ("synchronous_commit", "off"),
        ]);
        let mut connection = options.connect().await?;
        // Before the lock, which an older one may not have. It is one question, and no error there.
        Database::known(&mut connection).await?;
        // ponytail: a node that froze between two batches but is still there keeps the lock until it wakes, and history
        // waits. Give the lock a lease, as the core's, if that ever takes too long.
        let sql = "select pg_try_advisory_lock($1, $2)";
        if !sqlx::query_scalar(sql).bind(LOCK).bind(i32::from(self.shard)).fetch_one(&mut connection).await? {
            return Ok(None);
        }
        // Before anything is made in it, and only by whoever writes: the others ask for the lock again and again.
        Database::of(&mut connection).await?;
        // Our lock is enough. With sqlx's own, a leader that migrates its journal in the same database would wait.
        // ponytail: the lock is per shard. Two shards that migrate at once may make one fail, and it tries again.
        let mut migrator = sqlx::migrate!("./history");
        migrator.create_schema(SCHEMA);
        migrator.set_locking(false);
        // Changes of newer builds, which only add: history goes on after a roll-back.
        migrator.set_ignore_missing(true);
        // Not `run`: its future cannot be spawned with a single connection, which has to be the one with the lock.
        // sqlx has this one public for that reason, but leaves it out of its documentation, so any release may change
        // it. When sqlx is raised: does this still compile, does it still do all that `run` does and no more, and can
        // `run` on `&mut connection` be spawned by now? Then use that.
        migrator.run_direct(None, &mut connection, false).await?;
        sqlx::query("insert into projected (shard) values ($1) on conflict do nothing")
            .bind(self.shard)
            .execute(&mut connection)
            .await?;
        let sql = "select seq, time_ms from projected where shard = $1";
        let (cursor, time) = sqlx::query_as(sql).bind(self.shard).fetch_one(&mut connection).await?;
        Ok(Some(Projector { connection, shard: self.shard, cursor, time }))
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
    /// Its time; after a gap, that of the last fact before the gap.
    time: Ms,
}

impl Projector {
    pub fn cursor(&self) -> i64 {
        self.cursor
    }

    /// The time of the fact at the cursor. Right after a gap that fact is gone, and this is the time of the last one
    /// that was read before it. 0: none yet.
    pub fn time(&self) -> Ms {
        self.time
    }

    /// The facts right after the cursor, whose seqs follow from it: no caller can leave one out. After
    /// [`StoreError::NoVersion`] they are to be given to [`Projector::apply_with`], of this projector too.
    pub async fn apply(&mut self, facts: &[Fact]) -> Result<(), StoreError> {
        self.apply_with(facts, &[]).await
    }

    /// The same, and puts back those of `versions` that the facts make a run of. A version leaves history when its last
    /// run does, and the journal says only once that it is registered: an older one that is made current again is named
    /// by its next run and by nothing else. In the same transaction as the run, or it would leave again before it.
    pub async fn apply_with(&mut self, facts: &[Fact], versions: &[&Flow]) -> Result<(), StoreError> {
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
        let named = |known: &&&Flow| {
            facts.iter().any(|fact| {
                matches!(fact, Fact::RunCreated { flow, version, .. } if flow == known.id() && version == known.version())
            })
        };
        for flow in versions.iter().filter(named) {
            put_version(&mut batch, self.shard, flow, None).await?;
        }
        // Known already, and enabled only now: a gap's snapshot was later than the gap's end, and told of this fact
        // before it came. A feature is enabled once, so whatever has been blamed until now was not told apart.
        if known && facts.iter().any(enables_causes) {
            known = false;
            let sql = "update attempt set failed_by = null where shard = $1 and failed_by in ('task', 'platform')";
            sqlx::query(sql).bind(self.shard).execute(&mut *batch).await?;
        }
        let mut rows = Rows::load(&mut batch, self.shard, facts).await?;
        for fact in facts {
            known |= tells_causes(fact);
            rows.change(fact, known)?;
        }
        rows.store(&mut batch, self.shard).await?;
        batch.commit().await?;
        (self.cursor, self.time) = (cursor, last.at());
        Ok(())
    }

    /// The journal's first kept fact is `next`, of time `at`: the ones between it and the cursor are gone. `flows`:
    /// every version known by then. `causes`: the journal tells who caused a failure, as far as the caller knows. Both
    /// may be of a later moment than `next`. History holds only runs it saw whole, so those that had not ended are
    /// deleted, and later facts of a run it does not hold are passed over.
    pub async fn skip_to(&mut self, next: i64, at: Ms, flows: &[&Flow], causes: bool) -> Result<(), StoreError> {
        if next <= self.cursor + 1 {
            return Ok(()); // nothing is gone
        }
        let mut batch = self.connection.begin().await?;
        // `time_ms` stays: it is the time up to which history has read.
        let sql = "with moved as (
                       update projected set seq = $3 - 1, tells_causes = tells_causes or $5, moved_at = now()
                       where shard = $1 and seq = $2
                       returning shard, time_ms
                   )
                   insert into gap (shard, from_seq, to_seq, from_ms, to_ms)
                   select shard, $2 + 1, $3 - 1, nullif(time_ms, 0), $4 from moved";
        let skip = sqlx::query(sql).bind(self.shard).bind(self.cursor).bind(next).bind(at).bind(causes);
        let done = skip.execute(&mut *batch).await?;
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

/// Before the first server has written history there are no tables.
fn nothing_there<T: Default>(answer: Result<T, StoreError>) -> Result<T, StoreError> {
    match answer {
        Err(StoreError::Database(sqlx::Error::Database(error))) if error.code().as_deref() == Some("42P01") => {
            Ok(T::default())
        }
        answer => answer,
    }
}

/// From this fact on the journal tells who caused a failure. A reason is written only with the feature, so it shows it
/// too where a gap swallowed the fact that enabled it.
fn tells_causes(fact: &Fact) -> bool {
    enables_causes(fact) || matches!(fact, Fact::TaskFailed { reason: Some(_), .. })
}

fn enables_causes(fact: &Fact) -> bool {
    matches!(fact, Fact::FeatureEnabled { feature: Feature::FailureCause, .. })
}

/// As the journal writes it, and as history keeps it.
fn end_word(end: RunEnd) -> &'static str {
    match end {
        RunEnd::Succeeded => "succeeded",
        RunEnd::Failed => "failed",
        RunEnd::Cancelled => "cancelled",
    }
}

/// A word that a newer binary wrote.
fn unknown(word: &str) -> StoreError {
    sqlx::Error::Decode(format!("history holds a word this binary does not know: {word:?}").into()).into()
}

fn end_of(word: &str) -> Result<RunEnd, StoreError> {
    match word {
        "succeeded" => Ok(RunEnd::Succeeded),
        "failed" => Ok(RunEnd::Failed),
        "cancelled" => Ok(RunEnd::Cancelled),
        other => Err(unknown(other)),
    }
}

fn outcome_of(word: &str) -> Result<Outcome, StoreError> {
    match word {
        "succeeded" => Ok(Outcome::Succeeded),
        "failed" => Ok(Outcome::Failed),
        "cancelled" => Ok(Outcome::Cancelled),
        "abandoned" => Ok(Outcome::Abandoned),
        other => Err(unknown(other)),
    }
}

fn blame_of(word: &str) -> Result<Blame, StoreError> {
    match word {
        "task" => Ok(Blame::Task),
        "platform" => Ok(Blame::Platform),
        "lost" => Ok(Blame::Lost),
        other => Err(unknown(other)),
    }
}

/// A row of [`ended_runs`]: the run, and the task that failed it if it failed.
#[derive(sqlx::FromRow)]
struct EndedRow {
    run: RunId,
    flow: String,
    key: String,
    state: String,
    created_at_ms: Ms,
    started_at_ms: Option<Ms>,
    ended_at_ms: Ms,
    tasks: i64,
    tasks_done: i64,
    id: Option<String>,
    attempts: Option<i64>,
    agent: Option<String>,
    failed_at_ms: Option<Ms>,
    failed_by: Option<String>,
    reason: Option<String>,
}

impl EndedRow {
    fn read(self) -> Result<EndedRun, StoreError> {
        let failed = match (self.id, self.attempts, self.agent, self.failed_at_ms) {
            (Some(id), Some(attempts), Some(agent), Some(ended_at)) => {
                let by = self.failed_by.as_deref().map(blame_of).transpose()?;
                Some(FailedTask { id, attempts, agent, ended_at, by, reason: self.reason })
            }
            _ => None,
        };
        Ok(EndedRun {
            run: self.run,
            flow: self.flow,
            key: self.key,
            end: end_of(&self.state)?,
            created_at: self.created_at_ms,
            started_at: self.started_at_ms,
            ended_at: self.ended_at_ms,
            tasks: self.tasks,
            tasks_done: self.tasks_done,
            failed,
        })
    }
}

/// Text that no text column has held on its way here, which Postgres would refuse for a zero character. Names of
/// flows, versions, keys and agents are refused with one before they are journaled.
fn text(raw: &str) -> String {
    raw.replace('\0', "\u{fffd}")
}

fn unwritable(error: serde_json::Error) -> StoreError {
    sqlx::Error::Encode(error.into()).into()
}

/// A version that is there already is the same; at most its time of registration was not known.
// ponytail: a statement for each version, since `unnest` cannot give every row an array of its own. They are few.
async fn put_version(
    batch: &mut PgConnection,
    shard: i16,
    flow: &Flow,
    registered_at: Option<Ms>,
) -> Result<(), StoreError> {
    let graph = serde_json::to_string(flow.ir()).map_err(unwritable)?;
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
    /// Only what this batch adds: they can be large, so what is there is not read, and storing the row keeps it.
    #[sqlx(default)]
    outputs_json: Option<String>,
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
    fn read(self) -> Result<PastAttempt, StoreError> {
        Ok(PastAttempt {
            position: self.position,
            number: self.number,
            agent: self.agent,
            assigned_at: self.assigned_at_ms,
            started_at: self.started_at_ms,
            ended_at: self.ended_at_ms,
            outcome: self.outcome.as_deref().map(outcome_of).transpose()?,
            failed_by: self.failed_by.as_deref().map(blame_of).transpose()?,
            reason: self.reason,
        })
    }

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
    fn change(&mut self, fact: &Fact, causes: bool) -> Result<(), StoreError> {
        match fact {
            // Versions have been written already.
            Fact::FlowRegistered { .. }
            | Fact::LimitSet { .. }
            | Fact::FlowActivated { .. }
            | Fact::FlowDeactivated { .. }
            | Fact::Fired { .. }
            | Fact::FeatureEnabled { .. }
            | Fact::SchedulePaused { .. } => {}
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
                    row.state = end_word(*end).to_owned();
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
                let Some(row) = self.task(token.run, token.task) else { return Ok(()) };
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
            Fact::TaskSucceeded { at, token, outputs } => {
                self.done(token.run, token.task, *at, "succeeded");
                if let Some(row) = self.task(token.run, token.task) {
                    row.outputs_json = Some(serde_json::to_string(outputs).map_err(unwritable)?);
                }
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
        Ok(())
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
            outputs_json: None,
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
            .await
            .map_err(|error| match &error {
                // A run has no number of tasks if its version is not there.
                sqlx::Error::Database(refusal)
                    if refusal.kind() == ErrorKind::NotNullViolation
                        && refusal.try_downcast_ref::<PgDatabaseError>().and_then(PgDatabaseError::column)
                            == Some("tasks") =>
                {
                    StoreError::NoVersion
                }
                _ => error.into(),
            })?;
        let tasks = &self.tasks;
        let sql = "insert into task (shard, run, position, state, attempts, user_failures, infra_failures, ready_at_ms,
                                     ended_at_ms, outputs_json, id)
                   select $1, t.*, (select v.task_ids[t.position + 1] from run r join flow_version v
                                    on v.shard = $1 and v.flow = r.flow and v.version = r.version
                                    where r.shard = $1 and r.run = t.run)
                   from unnest($2::bigint[], $3::integer[], $4::text[], $5::bigint[], $6::bigint[], $7::bigint[],
                               $8::bigint[], $9::bigint[], $10::text[])
                       as t (run, position, state, attempts, user_failures, infra_failures, ready_at_ms, ended_at_ms,
                             outputs_json)
                   on conflict (shard, run, position) do update
                   set state = excluded.state, attempts = excluded.attempts, user_failures = excluded.user_failures,
                       infra_failures = excluded.infra_failures, ready_at_ms = excluded.ready_at_ms,
                       ended_at_ms = excluded.ended_at_ms,
                       outputs_json = coalesce(excluded.outputs_json, task.outputs_json)";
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
            .bind(column(tasks, |row| row.outputs_json.as_deref()))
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
        | Fact::FeatureEnabled { .. }
        | Fact::SchedulePaused { .. } => None,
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

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// A server that froze in the middle of a transaction must not hold it open: where the journal has the same
    /// database, Postgres could clean up nothing there, the row of the lease with it.
    #[tokio::test]
    async fn postgres_ends_an_idle_transaction_of_a_read_and_of_the_projector() {
        let Ok(admin_url) = std::env::var("TEST_DATABASE_URL") else {
            assert!(std::env::var_os("CI").is_none(), "SKIPPED: TEST_DATABASE_URL is not set (and CI is set)");
            return eprintln!("SKIPPED: TEST_DATABASE_URL is not set");
        };
        let admin = sqlx::PgPool::connect(&admin_url).await.unwrap();
        let name = "ostro_test_history_idle";
        crate::kit::create(&admin, name).await;
        let url = format!("{}/{name}", admin_url.rsplit_once('/').unwrap().0);
        let history = History::new(&url, 0).unwrap();
        let mut projector = history.projector().await.unwrap().unwrap();
        let show = "show idle_in_transaction_session_timeout";
        let read: String = history.pool.run(async |c| sqlx::query_scalar(show).fetch_one(c).await).await.unwrap();
        let write: String = sqlx::query_scalar(show).fetch_one(&mut projector.connection).await.unwrap();
        assert_eq!([read, write], ["1min", "1min"]);
        // And it finds out by itself that a server is gone.
        let sql = "select array[current_setting('tcp_keepalives_idle'), current_setting('tcp_keepalives_interval'),
                                current_setting('tcp_keepalives_count')]";
        let read: Vec<String> = history.pool.run(async |c| sqlx::query_scalar(sql).fetch_one(c).await).await.unwrap();
        let write: Vec<String> = sqlx::query_scalar(sql).fetch_one(&mut projector.connection).await.unwrap();
        assert_eq!([read, write], [["5", "1", "3"], ["5", "1", "3"]]);
        drop(projector);
        crate::kit::drop(&url).await;
    }

    /// Each would be a warning with the whole text of the statement: several for one batch of a slow database, for as
    /// long as it is slow. The projector's session starts from the same options.
    #[tokio::test]
    async fn a_slow_statement_of_history_is_not_logged() {
        let history = History::new("postgres://someone@db.test/d", 0).unwrap();
        let options = format!("{:?}", history.pool.connect_options());
        assert!(options.contains("slow_statements_level: Off"), "{options}");
    }
}
