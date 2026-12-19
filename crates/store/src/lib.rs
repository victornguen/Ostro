//! The journal in Postgres. This crate holds all SQL.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use ostro_core::graph::{Dag, Graph};
use ostro_core::model::{AttemptId, Change, DagRow, Ms, PoolRow, RunId, RunRow, TaskKey, TaskRow};
use ostro_core::{RestoreError, Rows};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};

mod journal;
pub use journal::{Entry, Held, LeaderInfo, MOST_BYTES, MOST_ROWS, NewFact, NewKey, Tail};

/// Larger values belong in object storage, which is not built yet. The schema enforces the same limit.
pub const MAX_XCOM_BYTES: usize = 64 * 1024;
const EVENT_DAYS_AHEAD: i32 = 7;
const EVENT_DAYS_KEPT: i32 = 30;
/// Sessions that are not a leader's. No holder may take this name: a takeover ends the old holder's sessions by name.
const PLAIN_NAME: &str = "ostro";

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("database: {0}")]
    Database(#[from] sqlx::Error),
    #[error("migration: {0}")]
    Migration(#[from] sqlx::migrate::MigrateError),
    #[error("a row cannot be read or written: {0}")]
    Row(#[from] serde_json::Error),
    #[error(transparent)]
    Restore(#[from] RestoreError),
    #[error("graph of {dag_id} is not valid: {reason}")]
    Graph { dag_id: String, reason: String },
    /// Invariant 3: another core is active now, or the journal no longer ends where the batch says. Nothing was
    /// written.
    #[error("epoch {0} cannot write: another core has taken the lease, or the journal moved")]
    Fenced(i64),
    /// Nothing was sent.
    #[error("a batch of {rows} rows and {bytes} bytes is over the limit")]
    TooBig { rows: usize, bytes: usize },
    /// A run key is taken already. Nothing was written: the leader that tried is wrong and steps down.
    #[error("run key taken: {0}")]
    KeyClash(sqlx::Error),
    /// The connection failed at or after `COMMIT`: the batch may or may not be in the journal.
    #[error("the outcome of a commit is unknown: {0}")]
    Unknown(sqlx::Error),
    #[error("{0:?} cannot be a session's application name")]
    Holder(String),
    /// A snapshot past the end of the journal would let partitions go that nothing covers.
    #[error("snapshot at seq {0} is past the end of the journal")]
    SnapshotAhead(i64),
}

/// The right to write, held until it expires or another core takes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Lease {
    pub epoch: i64,
    /// The database's clock at the moment of the takeover: all cores use this one, so it never jumps back.
    pub now: Ms,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct XCom {
    #[serde(flatten)]
    pub task: TaskKey,
    pub key: String,
    pub attempt: AttemptId,
    /// JSON as the Task SDK wrote it.
    pub value: String,
}

/// All writes of up to 10 ms.
#[derive(Debug, Default)]
pub struct Batch {
    pub changes: Vec<Change>,
    /// Values of accepted results.
    pub xcoms: Vec<XCom>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskStatus {
    pub key: TaskKey,
    pub task_id: String,
    pub state: String,
    pub try_number: u32,
}

/// `select` for [`RunRow`]s.
macro_rules! run_rows {
    () => {
        "select json_build_object('id', id, 'dag_id', dag_id, 'version', version, 'run_key', run_key,
                'kind', kind, 'state', state, 'logical_at', to_ms(logical_at),
                'interval_start', to_ms(interval_start), 'interval_end', to_ms(interval_end),
                'run_after', to_ms(run_after), 'created_at', to_ms(created_at),
                'started_at', to_ms(started_at), 'finished_at', to_ms(finished_at), 'conf', conf)::text
         from run"
    };
}

/// [`Store::find_runs`] returns at most this many. Whoever gets that many has to assume that there are more.
pub const MOST_RUNS: usize = 1000;

/// Empty fields do not restrict anything, but one of `run_keys`, `logical_at` and `before` must be set: without them
/// nothing is found.
#[derive(Debug, Default)]
pub struct RunFilter {
    pub logical_at: Vec<i64>,
    pub run_keys: Vec<String>,
    /// Only the latest run with an earlier logical date.
    pub before: Option<i64>,
    pub state: String,
}

#[derive(Debug, Clone)]
pub struct Store {
    pool: PgPool,
    shard: i16,
}

#[derive(Serialize)]
struct EventRow<'a> {
    run: RunId,
    task: Option<u16>,
    map: Option<i32>,
    state: serde_json::Value,
    try_number: Option<u32>,
    attempt: Option<i64>,
    worker: Option<&'a str>,
}

impl Store {
    pub async fn connect(url: &str, shard: i16, connections: u32) -> Result<Self, StoreError> {
        let options: PgConnectOptions = url.parse()?;
        // A commit that hangs would block the core for good. A core that fails steps down and starts over.
        let options =
            options.application_name(PLAIN_NAME).options([("statement_timeout", "30s"), ("lock_timeout", "10s")]);
        let pool = PgPoolOptions::new().max_connections(connections).acquire_timeout(Duration::from_secs(10));
        Ok(Self { pool: pool.connect_with(options).await?, shard })
    }

    /// Brings the schema up to date. Call it while holding the lease: a migration may lock tables that the active
    /// core writes.
    pub async fn migrate(&self) -> Result<(), StoreError> {
        // An index build may take longer than any statement of the core. The later setting wins.
        // Not under a leader's name either, so that a takeover cannot end a migration halfway.
        let options = (*self.pool.connect_options()).clone().application_name(PLAIN_NAME);
        let options = options.options([("statement_timeout", "0")]);
        let pool = PgPoolOptions::new().max_connections(1).connect_with(options).await?;
        let migrated = sqlx::migrate!().run(&pool).await;
        pool.close().await;
        Ok(migrated?)
    }

    /// Creates the schema in a database that has none. An existing one is left to [`Store::migrate`].
    pub async fn create(&self) -> Result<(), StoreError> {
        let sql = "select to_regclass('core_lease') is null";
        if sqlx::query_scalar(sql).fetch_one(&self.pool).await? {
            self.migrate().await?; // nodes that start together wait for each other there
        }
        Ok(())
    }

    /// Becomes the active core if nobody is, or if `holder` was it before. The epoch grows with every takeover.
    pub async fn take_lease(&self, holder: &str, lasts: Duration) -> Result<Option<Lease>, StoreError> {
        // Waits for a batch that the old core is writing at this moment: it holds a share lock on the row. A standby
        // that finds the lease held does not get that far: `on conflict` would lock the row even to find nothing to do.
        let sql = "
            insert into core_lease as l (shard, epoch, holder, expires_at)
            select $1, 1, $2, clock_timestamp() + $3 * interval '1 millisecond'
            where not exists (select from core_lease where shard = $1 and holder <> $2 and expires_at >= clock_timestamp())
            on conflict (shard) do update
            set epoch = l.epoch + 1, holder = excluded.holder, expires_at = clock_timestamp() + $3 * interval '1 millisecond'
            where l.expires_at < clock_timestamp() or l.holder = excluded.holder
            returning epoch, to_ms(clock_timestamp())";
        let row: Option<(i64, i64)> =
            sqlx::query_as(sql).bind(self.shard).bind(holder).bind(millis(lasts)).fetch_optional(&self.pool).await?;
        Ok(row.map(|(epoch, now)| Lease { epoch, now }))
    }

    /// False when another core has taken over.
    pub async fn renew_lease(&self, epoch: i64, lasts: Duration) -> Result<bool, StoreError> {
        let sql = "update core_lease set expires_at = clock_timestamp() + $3 * interval '1 millisecond'
                   where shard = $1 and epoch = $2";
        let done = sqlx::query(sql).bind(self.shard).bind(epoch).bind(millis(lasts)).execute(&self.pool).await?;
        Ok(done.rows_affected() == 1)
    }

    /// Creates the journal's partitions for the coming days. Without a partition for today nothing can be committed.
    pub async fn keep_partitions(&self) -> Result<(), StoreError> {
        let sql = "select keep_event_partitions($1, null)";
        sqlx::query(sql).bind(EVENT_DAYS_AHEAD).execute(&self.pool).await?;
        Ok(())
    }

    /// Drops the journal's partitions that are too old. That locks the journal for a moment.
    pub async fn drop_old_partitions(&self) -> Result<(), StoreError> {
        let sql = "select keep_event_partitions(0, $1)";
        sqlx::query(sql).bind(EVENT_DAYS_KEPT).execute(&self.pool).await?;
        Ok(())
    }

    /// Writes a batch in one statement, so in one transaction and one round trip. Invariant 3: every part of it reads
    /// from `lease`, which is empty unless `epoch` is still the active one, and which locks the lease until the end.
    // ponytail: rows travel as JSON. Switch to COPY or binary arrays if parsing shows up in batch write times.
    pub async fn commit(&self, epoch: i64, batch: &Batch) -> Result<(), StoreError> {
        let (mut dags, mut pools, mut runs, mut tasks) =
            (BTreeMap::new(), BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
        let (mut versions, mut events) = (Vec::new(), Vec::new());
        for change in &batch.changes {
            match change {
                Change::Version(dag) => versions.push(dag),
                Change::Dag(row) => drop(dags.insert(&row.dag_id, row)),
                Change::Pool(row) => drop(pools.insert(&row.name, row)),
                Change::Run(row) => {
                    runs.insert(row.id, row);
                    events.push(EventRow {
                        run: row.id,
                        task: None,
                        map: None,
                        state: serde_json::to_value(row.state)?,
                        try_number: None,
                        attempt: None,
                        worker: None,
                    });
                }
                Change::Task(row) => {
                    tasks.insert(row.key, row);
                    events.push(EventRow {
                        run: row.key.run,
                        task: Some(row.key.task),
                        map: Some(row.key.map),
                        state: serde_json::to_value(row.state)?,
                        try_number: Some(row.try_number),
                        attempt: row.attempt.or(row.accepted),
                        worker: row.worker.as_deref(),
                    });
                }
            }
        }
        let versions: BTreeMap<_, _> = versions
            .into_iter()
            .map(|dag| {
                let (dag_id, version) = (&dag.graph.dag_id, &dag.version);
                let row = serde_json::json!({"dag_id": dag_id, "version": version, "graph": dag.graph});
                ((dag_id, version), row)
            })
            .collect();
        let xcoms: BTreeMap<_, _> = batch.xcoms.iter().map(|xcom| ((xcom.task, &xcom.key), xcom)).collect();

        let written: i64 = sqlx::query_scalar(include_str!("commit.sql"))
            .bind(self.shard)
            .bind(epoch)
            .bind(json(versions.into_values())?)
            .bind(json(dags.into_values())?)
            .bind(json(pools.into_values())?)
            .bind(json(runs.into_values())?)
            .bind(json(tasks.into_values())?)
            .bind(json(events.into_iter())?)
            .bind(json(xcoms.into_values())?)
            .fetch_one(&self.pool)
            .await?;
        if written == 1 { Ok(()) } else { Err(StoreError::Fenced(epoch)) }
    }

    /// Everything a new core needs. Call it only after [`Store::take_lease`]: nobody else can write from then on.
    pub async fn load(&self) -> Result<Rows, StoreError> {
        #[derive(Deserialize)]
        struct Version {
            version: String,
            graph: Graph,
        }
        let versions: Vec<Version> = self
            .rows(
                "select json_build_object('version', v.version, 'graph', v.graph)::text from dag_version v
                 where v.shard = $1 and ((v.dag_id, v.version) in (select d.dag_id, d.version from dag d where d.shard = $1)
                    or (v.dag_id, v.version) in (select r.dag_id, r.version from run r
                                                 where r.shard = $1 and r.state in ('queued', 'running')))",
            )
            .await?;
        let versions = versions.into_iter().map(|row| {
            let dag_id = row.graph.dag_id.clone();
            let dag = Dag::new(row.graph, row.version);
            dag.map(Arc::new).map_err(|reason| StoreError::Graph { dag_id, reason: reason.to_string() })
        });
        let dags: Vec<DagRow> = self
            .rows(
                "select json_build_object('dag_id', dag_id, 'version', version, 'paused', paused,
                                          'next_run_at', to_ms(next_run_at))::text
                 from dag where shard = $1",
            )
            .await?;
        let pools: Vec<PoolRow> = self
            .rows("select json_build_object('name', name, 'slots', slots)::text from pool where shard = $1")
            .await?;
        let runs: Vec<RunRow> =
            self.rows(concat!(run_rows!(), " where shard = $1 and state in ('queued', 'running')")).await?;
        let tasks: Vec<TaskRow> = self
            .rows(
                "select json_build_object('run', t.run, 'task', t.task, 'map', t.map, 'state', t.state,
                        'try_number', t.try_number, 'losses', t.losses, 'attempt', t.attempt, 'worker', t.worker,
                        'accepted', t.accepted, 'ready_at', to_ms(t.ready_at), 'started_at', to_ms(t.started_at),
                        'try_started_at', to_ms(t.try_started_at), 'reschedules', t.reschedules,
                        'wake_at', to_ms(t.wake_at), 'finished_at', to_ms(t.finished_at), 'length', t.length)::text
                 from run r join task t on t.shard = r.shard and t.run = r.id
                 where r.shard = $1 and r.state in ('queued', 'running')",
            )
            .await?;
        Ok(Rows { versions: versions.collect::<Result<_, _>>()?, dags, pools, runs, tasks })
    }

    async fn rows<T: DeserializeOwned>(&self, sql: &'static str) -> Result<Vec<T>, StoreError> {
        let rows: Vec<String> = sqlx::query_scalar(sql).bind(self.shard).fetch_all(&self.pool).await?;
        rows.iter().map(|row| Ok(serde_json::from_str(row)?)).collect()
    }

    /// Runs of a DAG, finished or not, the latest first.
    pub async fn find_runs(&self, dag_id: &str, filter: &RunFilter) -> Result<Vec<RunRow>, StoreError> {
        // One statement for each way in: a statement for all of them would be planned once for the case that has none,
        // and then read every run of the DAG.
        let RunFilter { logical_at, run_keys, before, state } = filter;
        let most = if before.is_some() { 1 } else { MOST_RUNS as i64 };
        let rows: Vec<String> = if !run_keys.is_empty() {
            let sql = concat!(
                run_rows!(),
                " where shard = $1 and dag_id = $2 and run_key = any ($3)
                    and ($4::bigint[] = '{}' or logical_at = any (array(select from_ms(ms) from unnest($4) as ms)))
                    and ($5::bigint is null or logical_at < from_ms($5)) and ($6::text = '' or state = $6)
                  order by logical_at desc nulls last, id desc limit $7"
            );
            let query = sqlx::query_scalar(sql).bind(self.shard).bind(dag_id).bind(run_keys).bind(logical_at);
            query.bind(before).bind(state).bind(most).fetch_all(&self.pool).await?
        } else if !logical_at.is_empty() {
            let sql = concat!(
                run_rows!(),
                " where shard = $1 and dag_id = $2
                    and logical_at = any (array(select from_ms(ms) from unnest($3::bigint[]) as ms))
                    and ($4::bigint is null or logical_at < from_ms($4)) and ($5::text = '' or state = $5)
                  order by logical_at desc nulls last, id desc limit $6"
            );
            let query = sqlx::query_scalar(sql).bind(self.shard).bind(dag_id).bind(logical_at).bind(before);
            query.bind(state).bind(most).fetch_all(&self.pool).await?
        } else if let Some(before) = before {
            let sql = concat!(
                run_rows!(),
                " where shard = $1 and dag_id = $2 and logical_at < from_ms($3) and ($4::text = '' or state = $4)
                  order by logical_at desc nulls last, id desc limit 1"
            );
            let query = sqlx::query_scalar(sql).bind(self.shard).bind(dag_id).bind(before).bind(state);
            query.fetch_all(&self.pool).await?
        } else {
            Vec::new()
        };
        rows.iter().map(|row| Ok(serde_json::from_str(row)?)).collect()
    }

    /// Tasks of these runs, by run, task and map index.
    pub async fn tasks_of(&self, runs: &[RunId]) -> Result<Vec<TaskStatus>, StoreError> {
        // Each graph is read once per run, not once per task.
        let sql = "with names as materialized (
                       select r.id as run, (g.n - 1)::integer as task, g.task ->> 'id' as task_id
                       from run r join dag_version v on v.shard = r.shard and v.dag_id = r.dag_id and v.version = r.version,
                       jsonb_array_elements(v.graph -> 'tasks') with ordinality as g (task, n)
                       where r.shard = $1 and r.id = any ($2))
                   select t.run, t.task, t.map, n.task_id, t.state, t.try_number
                   from task t left join names n on n.run = t.run and n.task = t.task
                   where t.shard = $1 and t.run = any ($2) order by t.run, t.task, t.map";
        let rows: Vec<(RunId, i32, i32, String, String, i64)> =
            sqlx::query_as(sql).bind(self.shard).bind(runs).fetch_all(&self.pool).await?;
        let status = |(run, task, map, task_id, state, try_number): (RunId, i32, i32, String, String, i64)| {
            Ok(TaskStatus {
                key: TaskKey { run, task: u16::try_from(task).map_err(corrupt)?, map },
                task_id,
                state,
                try_number: u32::try_from(try_number).map_err(corrupt)?,
            })
        };
        rows.into_iter().map(status).collect()
    }

    /// Values of one key of one task, by map index. `map` selects a single instance.
    pub async fn xcoms(
        &self,
        dag_id: &str,
        run_key: &str,
        task_id: &str,
        key: &str,
        map: Option<i32>,
    ) -> Result<Vec<(i32, String)>, StoreError> {
        let sql = "select x.map, x.value from run r
                   join dag_version v on v.shard = r.shard and v.dag_id = r.dag_id and v.version = r.version
                   cross join lateral (select (n - 1)::integer as task
                                       from jsonb_array_elements(v.graph -> 'tasks') with ordinality as e (task, n)
                                       where e.task ->> 'id' = $4) as t
                   join xcom x on x.shard = r.shard and x.run = r.id and x.task = t.task and x.key = $5
                   join task a on a.shard = x.shard and a.run = x.run and a.task = x.task and a.map = x.map
                              and a.accepted = x.attempt
                   where r.shard = $1 and r.dag_id = $2 and r.run_key = $3 and ($6::integer is null or x.map = $6)
                   order by x.map";
        let query = sqlx::query_as(sql).bind(self.shard).bind(dag_id).bind(run_key).bind(task_id).bind(key).bind(map);
        Ok(query.fetch_all(&self.pool).await?)
    }
}

fn json<T: Serialize>(rows: impl Iterator<Item = T>) -> Result<Option<String>, serde_json::Error> {
    let rows: Vec<T> = rows.collect();
    if rows.is_empty() { Ok(None) } else { serde_json::to_string(&rows).map(Some) }
}

/// A row that the schema should not have let in.
fn corrupt(error: std::num::TryFromIntError) -> StoreError {
    StoreError::Database(sqlx::Error::Decode(Box::new(error)))
}

fn millis(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}
