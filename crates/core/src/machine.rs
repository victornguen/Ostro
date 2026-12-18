//! The state machine. Every change of a task goes through [`Core::update`], which keeps the queues, pool usage,
//! timers and worker load in step with the rows. [`Core::restore`] builds all of those from the rows alone.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use jiff::Timestamp;

use crate::graph::Dag;
use crate::model::{
    AttemptId, Change, DagRow, Effect, Event, Ms, Outcome, Output, PoolRow, RunId, RunKind, RunRow, RunState, Start,
    TaskKey, TaskRow, TaskState, WorkerId,
};
use crate::schedule::Schedule;
use crate::trigger::{Upstream, Verdict};

#[derive(Debug, Clone, Copy)]
pub struct Config {
    /// How long after the last sign of life a worker counts as dead. Must exceed the agent's own stop deadline.
    pub lease_ms: i64,
    /// How many attempts a task may lose together with their workers.
    pub max_losses: u32,
    /// Most instances one mapped task may have.
    pub max_map_length: u32,
}

impl Default for Config {
    fn default() -> Self {
        Self { lease_ms: 12 * 60_000, max_losses: 3, max_map_length: 1024 }
    }
}

/// Everything a new core needs to continue: the rows of the journal that are still in use.
#[derive(Debug, Clone, Default)]
pub struct Rows {
    pub versions: Vec<Arc<Dag>>,
    pub dags: Vec<DagRow>,
    pub pools: Vec<PoolRow>,
    /// Unfinished runs only.
    pub runs: Vec<RunRow>,
    /// Tasks of those runs.
    pub tasks: Vec<TaskRow>,
}

#[derive(Debug, thiserror::Error)]
#[error("journal is inconsistent: {0}")]
pub struct RestoreError(String);

#[derive(Debug, thiserror::Error)]
#[error("this lease epoch has issued all its ids")]
pub struct IdsExhausted;

/// The durable part of the state and every index derived from it, for comparing a live core with a rebuilt one.
/// Worker timers are left out: a rebuilt core gives every worker a fresh lease.
#[derive(Debug, PartialEq)]
pub struct Snapshot {
    dags: BTreeMap<String, (DagRow, BTreeSet<RunId>, BTreeSet<RunId>)>,
    pools: BTreeMap<String, (Option<u32>, u32)>,
    runs: BTreeMap<RunId, RunRow>,
    /// Unfinished, busy and running tasks of each run.
    counts: BTreeMap<RunId, [usize; 3]>,
    lanes: BTreeMap<(RunId, String), Lane>,
    tasks: BTreeMap<TaskKey, TaskRow>,
    live: BTreeMap<AttemptId, (WorkerId, TaskKey)>,
    timers: BTreeSet<(Ms, Timer)>,
    queues: BTreeMap<(String, String), BTreeSet<Place>>,
}

/// Ten years. The delay comes from a task, so it may be anything.
const LONGEST_SLEEP: Ms = 10 * 366 * 24 * 3_600_000;

/// Run keys that start with this belong to the schedule: a manual run must not take one.
pub const SCHEDULED: &str = "scheduled__";
/// A DAG that finishes at once could otherwise catch up on years in one batch. The rest is due at the next tick.
const MAX_TIMERS_PER_EVENT: usize = 1000;

/// Highest priority first, then the longest waiting.
type Place = (Reverse<i64>, Ms, TaskKey);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Timer {
    Task(TaskKey),
    Dag(String),
    Worker(WorkerId),
}

#[derive(Debug, Default)]
struct Pool {
    /// None while tasks name a pool that nobody has created: they wait.
    slots: Option<u32>,
    used: u32,
}

#[derive(Debug)]
struct DagEntry {
    row: DagRow,
    dag: Arc<Dag>,
    queued: BTreeSet<RunId>,
    running: BTreeSet<RunId>,
}

#[derive(Debug)]
struct Run {
    row: RunRow,
    dag: Arc<Dag>,
    tasks: BTreeMap<(u16, i32), TaskRow>,
    unfinished: usize,
    /// Tasks that will change state without another task finishing first.
    busy: usize,
    /// Limited by `max_active_tasks`.
    running: usize,
    /// Ready tasks by pool.
    lanes: BTreeMap<String, Lane>,
}

/// A run with room for n more tasks offers its n best ready tasks to each pool's queue and holds back the others. So
/// a full pool never keeps the run's tasks in another pool waiting, and whatever is best may always go first.
#[derive(Debug, Default, Clone, PartialEq)]
struct Lane {
    offered: BTreeSet<Place>,
    held: BTreeSet<Place>,
}

#[derive(Debug)]
struct Worker {
    group: String,
    capacity: u32,
    connected: bool,
    seq: u64,
    deadline: Ms,
    running: BTreeMap<AttemptId, TaskKey>,
}

impl Worker {
    fn free(&self) -> u32 {
        let busy = u32::try_from(self.running.len()).unwrap_or(u32::MAX);
        if self.connected { self.capacity.saturating_sub(busy) } else { 0 }
    }
}

#[derive(Debug)]
pub struct Core {
    config: Config,
    epoch: i64,
    /// Ids are `epoch << 32 | issued`: once this is spent, the next one would repeat an id of another epoch.
    issued: u32,
    dags: BTreeMap<String, DagEntry>,
    pools: BTreeMap<String, Pool>,
    runs: BTreeMap<RunId, Run>,
    workers: BTreeMap<WorkerId, Worker>,
    /// Connected workers with room, by group; the least loaded is last.
    idle: BTreeMap<String, BTreeSet<(u32, WorkerId)>>,
    /// Ready tasks by pool and worker group. Empty queues are removed.
    queues: Queues,
    timers: BTreeSet<(Ms, Timer)>,
    out: Output,
}

impl Core {
    /// `epoch` is the lease epoch. It must grow with every takeover: it makes new ids unique.
    pub fn restore(epoch: i64, config: Config, rows: Rows, now: Ms) -> Result<Self, RestoreError> {
        let mut core = Self {
            config,
            epoch,
            issued: 0,
            dags: BTreeMap::new(),
            pools: BTreeMap::new(),
            runs: BTreeMap::new(),
            workers: BTreeMap::new(),
            idle: BTreeMap::new(),
            queues: BTreeMap::new(),
            timers: BTreeSet::new(),
            out: Output::default(),
        };
        let versions: BTreeMap<(String, String), Arc<Dag>> =
            rows.versions.into_iter().map(|dag| ((dag.graph.dag_id.clone(), dag.version.clone()), dag)).collect();
        let version = |dag_id: &str, version: &str| {
            let found = versions.get(&(dag_id.to_owned(), version.to_owned())).cloned();
            found.ok_or_else(|| RestoreError(format!("version {version} of {dag_id} is missing")))
        };
        for row in rows.pools {
            core.pools.entry(row.name).or_default().slots = Some(row.slots);
        }
        for row in rows.dags {
            let dag = version(&row.dag_id, &row.version)?;
            let entry = DagEntry { row, dag, queued: BTreeSet::new(), running: BTreeSet::new() };
            core.dags.insert(entry.row.dag_id.clone(), entry);
        }
        for row in rows.runs {
            let dag = version(&row.dag_id, &row.version)?;
            let entry =
                core.dags.get_mut(&row.dag_id).ok_or_else(|| RestoreError(format!("{} is missing", row.dag_id)))?;
            match row.state {
                RunState::Queued => entry.queued.insert(row.id),
                RunState::Running => entry.running.insert(row.id),
                RunState::Success | RunState::Failed => return Err(RestoreError(format!("run {} is over", row.id))),
            };
            core.runs.insert(row.id, Run::new(row, dag));
        }
        for row in rows.tasks {
            let run = core.runs.get(&row.key.run).ok_or_else(|| RestoreError(format!("{:?} has no run", row.key)))?;
            if usize::from(row.key.task) >= run.dag.graph.tasks.len() {
                return Err(RestoreError(format!("{:?} is not in its graph", row.key)));
            }
            let timed = match row.state {
                TaskState::Ready => row.ready_at.is_some(),
                TaskState::Sleeping => row.wake_at.is_some(),
                _ => true,
            };
            if !timed {
                return Err(RestoreError(format!("{:?} is {:?} without its time", row.key, row.state)));
            }
            if row.state == TaskState::Running {
                let (Some(worker), Some(_)) = (&row.worker, row.attempt) else {
                    return Err(RestoreError(format!("{:?} runs nowhere", row.key)));
                };
                let group = run.dag.graph.worker_group.clone();
                // It may have been silent for a while, but only the old core knows: its lease starts over.
                core.workers.entry(worker.clone()).or_insert_with(|| Worker::silent(group, now + config.lease_ms));
            }
            core.enter(&row);
            if let Some(run) = core.runs.get_mut(&row.key.run) {
                run.tasks.insert((row.key.task, row.key.map), row);
            }
        }
        for run in core.runs.keys().copied().collect::<Vec<_>>() {
            core.balance(run);
        }
        for (id, worker) in &core.workers {
            core.timers.insert((worker.deadline, Timer::Worker(id.clone())));
        }
        for dag_id in core.dags.keys().cloned().collect::<Vec<_>>() {
            core.arm(&dag_id);
        }
        Ok(core)
    }

    pub fn snapshot(&self) -> Snapshot {
        let tasks = self.runs.values().flat_map(|run| run.tasks.values());
        Snapshot {
            queues: self.queues.clone(),
            dags: self
                .dags
                .iter()
                .map(|(id, entry)| (id.clone(), (entry.row.clone(), entry.queued.clone(), entry.running.clone())))
                .collect(),
            pools: self
                .pools
                .iter()
                .filter(|(_, pool)| pool.slots.is_some() || pool.used > 0)
                .map(|(name, pool)| (name.clone(), (pool.slots, pool.used)))
                .collect(),
            runs: self.runs.iter().map(|(&id, run)| (id, run.row.clone())).collect(),
            counts: self.runs.iter().map(|(&id, run)| (id, [run.unfinished, run.busy, run.running])).collect(),
            lanes: self
                .runs
                .iter()
                .flat_map(|(&id, run)| run.lanes.iter().map(move |(pool, lane)| ((id, pool.clone()), lane.clone())))
                .collect(),
            tasks: tasks.map(|row| (row.key, row.clone())).collect(),
            live: self
                .workers
                .iter()
                .flat_map(|(id, worker)| worker.running.iter().map(|(&attempt, &key)| (attempt, (id.clone(), key))))
                .collect(),
            timers: self.timers.iter().filter(|(_, timer)| !matches!(timer, Timer::Worker(_))).cloned().collect(),
        }
    }

    /// Fails once this epoch has issued all its ids. The core then creates no runs and starts no tasks, and the
    /// caller has to give up the lease: the next epoch starts over.
    pub fn ids_left(&self) -> Result<(), IdsExhausted> {
        if self.issued == u32::MAX { Err(IdsExhausted) } else { Ok(()) }
    }

    /// When [`Event::Tick`] has something to do next.
    pub fn next_wakeup(&self) -> Option<Ms> {
        self.timers.first().map(|(at, _)| *at)
    }

    pub fn has_active_run(&self, dag_id: &str, run_key: &str) -> bool {
        self.dags.get(dag_id).is_some_and(|entry| {
            let runs = entry.queued.iter().chain(&entry.running);
            runs.filter_map(|id| self.runs.get(id)).any(|run| run.row.run_key == run_key)
        })
    }

    pub fn has_dag(&self, dag_id: &str) -> bool {
        self.dags.contains_key(dag_id)
    }

    /// (ready tasks waiting in queues, running tasks, unfinished runs)
    pub fn load(&self) -> (usize, usize, usize) {
        let waiting = self.queues.values().map(BTreeSet::len).sum();
        (waiting, self.workers.values().map(|w| w.running.len()).sum(), self.runs.len())
    }

    pub fn handle(&mut self, event: Event, now: Ms) -> Output {
        match event {
            Event::PutDag(dag) => self.put_dag(dag, now),
            Event::PauseDag { dag_id, paused } => self.pause_dag(&dag_id, paused, now),
            Event::PutPool(row) => {
                self.pools.entry(row.name.clone()).or_default().slots = Some(row.slots);
                self.out.changes.push(Change::Pool(row));
            }
            Event::Trigger { dag_id, run_key, logical_at, conf } => {
                self.trigger(&dag_id, run_key, logical_at, conf, now)
            }
            Event::Tick => {}
            Event::WorkerUp { worker, group, capacity, seq, known } => {
                self.worker_up(worker, group, capacity, seq, &known, now)
            }
            Event::Heartbeat { worker, seq } => self.heartbeat(worker, seq, now),
            Event::WorkerCut { worker } => self.with_worker(&worker, |w| w.connected = false),
            Event::WorkerGone { worker } => self.worker_gone(&worker, now),
            Event::Started { key, attempt } => self.started(key, attempt, now),
            Event::Finished { worker, key, attempt, outcome } => self.finished(worker, key, attempt, outcome, now),
        }
        self.run_timers(now);
        self.dispatch();
        std::mem::take(&mut self.out)
    }

    // --- DAGs and runs

    fn put_dag(&mut self, dag: Arc<Dag>, now: Ms) {
        let dag_id = dag.graph.dag_id.clone();
        let known = self.dags.get(&dag_id);
        if known.is_some_and(|entry| entry.row.version == dag.version) {
            return;
        }
        // Changing the schedule of a known DAG starts from now; it never recreates runs of the past. New start and end
        // dates apply to the runs that are not created yet.
        let next_run_at = match known {
            None => first_run(&dag, now),
            Some(entry) => {
                let schedule = dag.graph.schedule.as_ref();
                let next = if entry.dag.graph.schedule == dag.graph.schedule {
                    entry.row.next_run_at
                } else {
                    schedule.and_then(|schedule| schedule.after(now))
                };
                let first = match (schedule, dag.graph.start_ms) {
                    (Some(schedule), Some(start)) => first_after(schedule, start),
                    _ => next,
                };
                next.zip(first).map(|(next, first)| next.max(first)).filter(|&at| before_end(&dag, at))
            }
        };
        let row = DagRow {
            dag_id: dag_id.clone(),
            version: dag.version.clone(),
            paused: known.is_some_and(|entry| entry.row.paused),
            next_run_at,
        };
        self.out.changes.push(Change::Version(dag.clone()));
        self.disarm(&dag_id);
        match self.dags.get_mut(&dag_id) {
            Some(entry) => {
                entry.dag = dag;
                entry.row = row.clone();
            }
            None => {
                let entry = DagEntry { row: row.clone(), dag, queued: BTreeSet::new(), running: BTreeSet::new() };
                self.dags.insert(dag_id.clone(), entry);
            }
        }
        self.out.changes.push(Change::Dag(row));
        self.promote(&dag_id, now);
        self.arm(&dag_id);
    }

    /// As in Airflow: a paused DAG gets no new runs and starts no queued run and no task. What runs goes on, and
    /// its results are taken as usual.
    fn pause_dag(&mut self, dag_id: &str, paused: bool, now: Ms) {
        self.disarm(dag_id);
        let Some(entry) = self.dags.get_mut(dag_id) else { return };
        entry.row.paused = paused;
        self.out.changes.push(Change::Dag(entry.row.clone()));
        for run in entry.running.clone() {
            self.balance(run);
        }
        self.promote(dag_id, now);
        self.arm(dag_id);
    }

    /// When the DAG's next run may be created, or None while something else has to happen first.
    fn due(&self, dag_id: &str) -> Option<Ms> {
        let entry = self.dags.get(dag_id)?;
        let unfinished = entry.queued.len() + entry.running.len();
        let allowed = !entry.row.paused && unfinished < entry.dag.graph.max_active_runs as usize;
        entry.row.next_run_at.filter(|_| allowed)
    }

    fn arm(&mut self, dag_id: &str) {
        if let Some(at) = self.due(dag_id) {
            self.timers.insert((at, Timer::Dag(dag_id.to_owned())));
        }
    }

    fn disarm(&mut self, dag_id: &str) {
        if let Some(at) = self.due(dag_id) {
            self.timers.remove(&(at, Timer::Dag(dag_id.to_owned())));
        }
    }

    fn create_due_run(&mut self, dag_id: &str, now: Ms) {
        if self.due(dag_id).is_none_or(|at| at > now) {
            return;
        }
        self.disarm(dag_id);
        let Some(id) = self.issue() else { return self.arm(dag_id) };
        let Some(entry) = self.dags.get_mut(dag_id) else { return };
        let (Some(schedule), Some(planned)) = (&entry.dag.graph.schedule, entry.row.next_run_at) else { return };
        // Without catchup only the latest missed run is made up for.
        let latest = if entry.dag.graph.catchup { None } else { schedule.at_or_before(now) };
        let due = latest.map_or(planned, |latest| latest.max(planned));
        let slot = schedule.slot(due);
        entry.row.next_run_at =
            schedule.after(due).filter(|&next| entry.dag.graph.end_ms.is_none_or(|end| next <= end));
        self.out.changes.push(Change::Dag(entry.row.clone()));
        if entry.dag.graph.end_ms.is_none_or(|end| due <= end) {
            let row = RunRow {
                id,
                dag_id: dag_id.to_owned(),
                version: entry.row.version.clone(),
                run_key: format!("{SCHEDULED}{}", iso(due)),
                kind: RunKind::Scheduled,
                state: RunState::Queued,
                logical_at: Some(slot.logical),
                interval_start: Some(slot.interval_start),
                interval_end: Some(slot.interval_end),
                run_after: due,
                created_at: now,
                started_at: None,
                finished_at: None,
                conf: serde_json::json!({}),
            };
            self.create_run(row, now);
        }
        self.arm(dag_id);
    }

    fn trigger(&mut self, dag_id: &str, run_key: String, logical_at: Option<Ms>, conf: serde_json::Value, now: Ms) {
        if run_key.starts_with(SCHEDULED) || self.has_active_run(dag_id, &run_key) {
            return;
        }
        let Some(entry) = self.dags.get(dag_id) else { return };
        let version = entry.row.version.clone();
        let Some(id) = self.issue() else { return };
        let row = RunRow {
            id,
            dag_id: dag_id.to_owned(),
            version,
            run_key,
            kind: RunKind::Manual,
            state: RunState::Queued,
            logical_at,
            interval_start: logical_at,
            interval_end: logical_at,
            run_after: logical_at.unwrap_or(now),
            created_at: now,
            started_at: None,
            finished_at: None,
            conf,
        };
        self.disarm(dag_id);
        self.create_run(row, now);
        self.arm(dag_id);
    }

    /// The caller re-arms the DAG's timer: creating a run may reach `max_active_runs`.
    fn create_run(&mut self, row: RunRow, now: Ms) {
        let dag_id = row.dag_id.clone();
        let Some(entry) = self.dags.get_mut(&dag_id) else { return };
        entry.queued.insert(row.id);
        self.out.created = Some(row.id);
        self.out.changes.push(Change::Run(row.clone()));
        self.runs.insert(row.id, Run::new(row, entry.dag.clone()));
        self.promote(&dag_id, now);
    }

    /// Starts queued runs while the DAG is below its limit.
    fn promote(&mut self, dag_id: &str, now: Ms) {
        while let Some(entry) = self.dags.get_mut(dag_id) {
            if entry.row.paused || entry.running.len() >= entry.dag.graph.max_active_runs as usize {
                return;
            }
            let Some(id) = entry.queued.pop_first() else { return };
            entry.running.insert(id);
            let Some(run) = self.runs.get_mut(&id) else { return };
            run.row.state = RunState::Running;
            run.row.started_at = Some(now);
            self.out.changes.push(Change::Run(run.row.clone()));
            let count = run.dag.graph.tasks.len() as u16;
            for task in 0..count {
                self.insert(TaskRow::new(TaskKey { run: id, task, map: -1 }));
            }
            self.advance(id, (0..count).collect(), now);
        }
    }

    /// Looks again at the tasks in `dirty` and at everything that follows from them.
    fn advance(&mut self, run_id: RunId, mut dirty: Vec<u16>, now: Ms) {
        while let Some(task) = dirty.pop() {
            let Some(run) = self.runs.get(&run_id) else { return };
            let key = TaskKey { run: run_id, task, map: -1 };
            if run.tasks.get(&(task, -1)).is_none_or(|row| row.state != TaskState::Waiting) {
                continue;
            }
            let state = match run.verdict(task) {
                Verdict::Wait => continue,
                Verdict::Skip => TaskState::Skipped,
                Verdict::UpstreamFailed => TaskState::UpstreamFailed,
                Verdict::Run => match run.instances(task) {
                    None => TaskState::Ready,
                    Some(Some(0)) => TaskState::Skipped,
                    Some(Some(count)) if count <= self.config.max_map_length => {
                        self.expand(key, count, now);
                        continue;
                    }
                    Some(_) => TaskState::UpstreamFailed,
                },
            };
            if state.is_final() {
                dirty.extend(&run.dag.next[usize::from(task)]);
            }
            self.update(key, |row| {
                row.state = state;
                if state == TaskState::Ready {
                    row.ready_at = Some(now);
                } else {
                    row.finished_at = Some(now);
                }
            });
        }
        self.finish_run(run_id, now);
    }

    fn expand(&mut self, key: TaskKey, count: u32, now: Ms) {
        // Instances first: the run must never look finished in between.
        for map in 0..count as i32 {
            let mut row = TaskRow::new(TaskKey { map, ..key });
            row.state = TaskState::Ready;
            row.ready_at = Some(now);
            self.insert(row);
        }
        self.update(key, |row| {
            row.state = TaskState::Expanded;
            row.finished_at = Some(now);
        });
    }

    fn finish_run(&mut self, run_id: RunId, now: Ms) {
        let Some(run) = self.runs.get_mut(&run_id) else { return };
        // Nothing is left to do, or what is left waits for something that cannot happen any more.
        if run.busy > 0 {
            return;
        }
        let broken = |state| matches!(state, TaskState::Failed | TaskState::UpstreamFailed);
        let failed = run.unfinished > 0
            || run.tasks.values().any(|row| run.dag.leaf[usize::from(row.key.task)] && broken(row.state));
        run.row.state = if failed { RunState::Failed } else { RunState::Success };
        run.row.finished_at = Some(now);
        self.out.changes.push(Change::Run(run.row.clone()));
        let dag_id = run.row.dag_id.clone();
        self.disarm(&dag_id);
        self.runs.remove(&run_id);
        if let Some(entry) = self.dags.get_mut(&dag_id) {
            entry.running.remove(&run_id);
        }
        self.promote(&dag_id, now);
        self.arm(&dag_id);
    }

    // --- tasks

    fn insert(&mut self, row: TaskRow) {
        let run_id = row.key.run;
        self.enter(&row);
        self.out.changes.push(Change::Task(row.clone()));
        if let Some(run) = self.runs.get_mut(&run_id) {
            run.tasks.insert((row.key.task, row.key.map), row);
        }
        self.balance(run_id);
    }

    /// The only way a task row changes.
    fn update(&mut self, key: TaskKey, change: impl FnOnce(&mut TaskRow)) {
        let Some(mut row) = self.row(key).cloned() else { return };
        self.leave(&row);
        change(&mut row);
        self.enter(&row);
        self.out.changes.push(Change::Task(row.clone()));
        if let Some(run) = self.runs.get_mut(&key.run) {
            run.tasks.insert((key.task, key.map), row);
        }
        self.balance(key.run);
    }

    fn row(&self, key: TaskKey) -> Option<&TaskRow> {
        self.runs.get(&key.run)?.tasks.get(&(key.task, key.map))
    }

    /// Adds a row to the indexes its state belongs to.
    fn enter(&mut self, row: &TaskRow) {
        let Some(run) = self.runs.get_mut(&row.key.run) else { return };
        let dag = run.dag.clone();
        let task = dag.task(row.key.task);
        run.unfinished += usize::from(!row.state.is_final());
        run.busy += usize::from(!row.state.is_final() && row.state != TaskState::Waiting);
        match row.state {
            TaskState::Ready => {
                let place = (Reverse(task.priority), row.ready_at.unwrap_or_default(), row.key);
                run.lanes.entry(task.pool.clone()).or_default().held.insert(place);
            }
            TaskState::Running => {
                run.running += 1;
                self.pools.entry(task.pool.clone()).or_default().used += task.pool_slots;
                if let (Some(worker), Some(attempt)) = (&row.worker, row.attempt) {
                    self.with_worker(worker, |w| {
                        w.running.insert(attempt, row.key);
                    });
                }
            }
            TaskState::Sleeping => {
                self.timers.insert((row.wake_at.unwrap_or_default(), Timer::Task(row.key)));
            }
            _ => {}
        }
    }

    /// Removes a row from the indexes its state belonged to. Mirrors [`Core::enter`].
    fn leave(&mut self, row: &TaskRow) {
        let Some(run) = self.runs.get_mut(&row.key.run) else { return };
        let dag = run.dag.clone();
        let task = dag.task(row.key.task);
        run.unfinished -= usize::from(!row.state.is_final());
        run.busy -= usize::from(!row.state.is_final() && row.state != TaskState::Waiting);
        match row.state {
            TaskState::Ready => {
                let place = (Reverse(task.priority), row.ready_at.unwrap_or_default(), row.key);
                if let Some(lane) = run.lanes.get_mut(&task.pool)
                    && !lane.held.remove(&place)
                    && lane.offered.remove(&place)
                {
                    unqueue(&mut self.queues, (task.pool.clone(), dag.graph.worker_group.clone()), &place);
                }
            }
            TaskState::Running => {
                run.running -= 1;
                if let Some(pool) = self.pools.get_mut(&task.pool) {
                    pool.used -= task.pool_slots;
                }
                if let (Some(worker), Some(attempt)) = (&row.worker, row.attempt) {
                    self.with_worker(worker, |w| {
                        w.running.remove(&attempt);
                    });
                }
            }
            TaskState::Sleeping => {
                self.timers.remove(&(row.wake_at.unwrap_or_default(), Timer::Task(row.key)));
            }
            _ => {}
        }
    }

    /// Restores what [`Lane`] promises after tasks became ready, started or finished.
    fn balance(&mut self, run_id: RunId) {
        let Some(run) = self.runs.get_mut(&run_id) else { return };
        // A paused DAG offers nothing, so its tasks cannot stand in front of others in a queue either.
        let paused = self.dags.get(&run.row.dag_id).is_some_and(|entry| entry.row.paused);
        let room = if paused { 0 } else { (run.dag.graph.max_active_tasks as usize).saturating_sub(run.running) };
        for (pool, lane) in &mut run.lanes {
            let queue = || (pool.clone(), run.dag.graph.worker_group.clone());
            while lane.offered.len() > room || lane.held.first() < lane.offered.last() && !lane.held.is_empty() {
                let Some(place) = lane.offered.pop_last() else { break };
                unqueue(&mut self.queues, queue(), &place);
                lane.held.insert(place);
                if lane.offered.len() < room
                    && let Some(place) = lane.held.pop_first()
                {
                    self.queues.entry(queue()).or_default().insert(place);
                    lane.offered.insert(place);
                }
            }
            while lane.offered.len() < room {
                let Some(place) = lane.held.pop_first() else { break };
                self.queues.entry(queue()).or_default().insert(place);
                lane.offered.insert(place);
            }
        }
        run.lanes.retain(|_, lane| !lane.offered.is_empty() || !lane.held.is_empty());
    }

    /// Gives ready tasks to workers. Only the first task of each queue is looked at: if it does not fit, nothing
    /// behind it may overtake, so a task that needs many slots cannot starve.
    // ponytail: scans every non-empty (pool, group) queue per start; index them by first place if there are hundreds.
    fn dispatch(&mut self) {
        loop {
            let fits = |((pool, group), places): (&(String, String), &BTreeSet<Place>)| {
                let place = *places.first()?;
                let task = self.runs.get(&place.2.run)?.dag.task(place.2.task);
                let pool = self.pools.get(pool)?;
                let room = pool.slots?.checked_sub(pool.used).is_some_and(|free| task.pool_slots <= free);
                let worker = &self.idle.get(group)?.last()?.1;
                room.then(|| (place, worker.clone()))
            };
            let Some((place, worker)) = self.queues.iter().filter_map(fits).min() else { return };
            // Starting a task removes its place from the queues. A place that no ready row has would be picked again
            // and again: the indexes disagree with the rows, and a task left waiting is better than a hang.
            if self.row(place.2).is_none_or(|row| row.state != TaskState::Ready || row.ready_at != Some(place.1)) {
                return;
            }
            let Some(attempt) = self.issue() else { return };
            self.update(place.2, |row| {
                row.state = TaskState::Running;
                row.attempt = Some(attempt);
                row.worker = Some(worker.clone());
                row.started_at = None;
            });
            self.send_start(place.2, &worker);
        }
    }

    fn send_start(&mut self, key: TaskKey, worker: &str) {
        let (Some(run), Some(to)) = (self.runs.get(&key.run), self.workers.get(worker)) else { return };
        let Some(row) = run.tasks.get(&(key.task, key.map)) else { return };
        let Some(attempt) = row.attempt else { return };
        let task = run.dag.task(key.task);
        let start = Start {
            key,
            attempt,
            heard: to.seq,
            task_id: task.id.clone(),
            file: run.dag.graph.file.clone(),
            mode: task.mode,
            try_number: row.try_number,
            max_tries: task.retries,
            reschedules: row.reschedules,
            try_started_at: row.try_started_at,
            run: run.row.clone(),
        };
        self.out.effects.push(Effect::Start { worker: worker.to_owned(), start: Box::new(start) });
    }

    fn started(&mut self, key: TaskKey, attempt: AttemptId, now: Ms) {
        if self.row(key).is_some_and(|row| row.attempt == Some(attempt) && row.started_at.is_none()) {
            self.update(key, |row| {
                row.started_at = Some(now);
                row.try_started_at.get_or_insert(now);
            });
        }
    }

    fn finished(&mut self, worker: WorkerId, key: TaskKey, attempt: AttemptId, outcome: Outcome, now: Ms) {
        let row = self.row(key);
        if row.is_some_and(|row| row.accepted == Some(attempt)) {
            return self.out.effects.push(Effect::Accepted { worker, attempt });
        }
        if row.is_none_or(|row| row.attempt != Some(attempt)) {
            return self.out.effects.push(Effect::Rejected { worker, attempt });
        }
        self.out.effects.push(Effect::Accepted { worker, attempt });
        if outcome == Outcome::Lost {
            return self.lose(key, now);
        }
        self.out.accepted = Some(key);
        let Some(run) = self.runs.get(&key.run) else { return };
        let dag = run.dag.clone();
        let task = dag.task(key.task);
        let mut dirty = Vec::new();
        if let Outcome::Success { skip, .. } = &outcome {
            for (task_id, map) in skip {
                let Some(position) = dag.position(task_id) else { continue };
                let target = TaskKey { run: key.run, task: position, map: *map };
                let open = |state| matches!(state, TaskState::Waiting | TaskState::Ready | TaskState::Sleeping);
                if target != key && self.row(target).is_some_and(|row| open(row.state)) {
                    self.update(target, |row| {
                        row.state = TaskState::Skipped;
                        row.finished_at = Some(now);
                    });
                    dirty.extend(&dag.next[usize::from(position)]);
                }
            }
        }
        self.update(key, |row| {
            row.accepted = row.attempt.take();
            row.worker = None;
            row.state = match outcome {
                Outcome::Success { length, .. } => {
                    row.length = length;
                    TaskState::Success
                }
                Outcome::Skipped => TaskState::Skipped,
                Outcome::Failed { retry: true, delay_ms } if row.try_number <= task.retries => {
                    let delay = delay_ms.unwrap_or_else(|| retry_delay(task, row.try_number));
                    row.wake_at = Some(now + delay.clamp(0, LONGEST_SLEEP));
                    row.try_number += 1;
                    row.reschedules = 0;
                    row.try_started_at = None;
                    TaskState::Sleeping
                }
                Outcome::Reschedule { at } => {
                    row.wake_at = Some(at.clamp(now, now + LONGEST_SLEEP));
                    row.reschedules += 1;
                    TaskState::Sleeping
                }
                Outcome::Failed { .. } | Outcome::Lost => TaskState::Failed,
            };
            if row.state.is_final() {
                row.finished_at = Some(now);
            }
        });
        if self.row(key).is_some_and(|row| row.state.is_final()) {
            dirty.extend(&dag.next[usize::from(key.task)]);
        }
        self.advance(key.run, dirty, now);
    }

    /// The attempt is gone without a result. Call only when its process cannot be running any more.
    fn lose(&mut self, key: TaskKey, now: Ms) {
        let limit = self.config.max_losses;
        self.update(key, |row| {
            row.attempt = None;
            row.worker = None;
            row.losses += 1;
            if row.losses < limit {
                row.state = TaskState::Ready;
                row.ready_at = Some(now);
            } else {
                row.state = TaskState::Failed;
                row.finished_at = Some(now);
            }
        });
        if self.row(key).is_some_and(|row| row.state.is_final()) {
            let dirty = self.runs.get(&key.run).map(|run| run.dag.next[usize::from(key.task)].clone());
            self.advance(key.run, dirty.unwrap_or_default(), now);
        }
    }

    // --- workers and timers

    /// Keeps the list of workers with room in step with any change to a worker.
    fn with_worker(&mut self, id: &str, change: impl FnOnce(&mut Worker)) {
        let Some(worker) = self.workers.get_mut(id) else { return };
        let before = (worker.group.clone(), worker.free());
        change(worker);
        let after = (worker.group.clone(), worker.free());
        if before == after {
            return;
        }
        for ((group, free), add) in [(before, false), (after, true)] {
            if free == 0 {
                continue;
            }
            let idle = self.idle.entry(group).or_default();
            if add {
                idle.insert((free, id.to_owned()));
            } else {
                idle.remove(&(free, id.to_owned()));
            }
        }
    }

    fn worker_up(&mut self, id: WorkerId, group: String, capacity: u32, seq: u64, known: &[AttemptId], now: Ms) {
        let last = self.workers.get(&id).map(|worker| worker.seq);
        self.workers.entry(id.clone()).or_insert_with(|| Worker::silent(group.clone(), now));
        // An overtaken message renews nothing, but its list still counts: it may be the only one that shows a lost
        // start. Acting on an old list is harmless, because ids are never reused and agents ignore repeated starts.
        if last.is_none_or(|last| seq > last) {
            self.hear(&id, seq, now);
        }
        self.with_worker(&id, |worker| {
            worker.group = group;
            worker.capacity = capacity;
            worker.connected = true;
        });
        let Some(worker) = self.workers.get(&id) else { return };
        let running = worker.running.clone();
        for &attempt in known.iter().filter(|attempt| !running.contains_key(attempt)) {
            self.out.effects.push(Effect::Stop { worker: id.clone(), attempt });
        }
        // The start was lost on the way. The agent ignores it if it has seen it after all.
        for (_, &key) in running.iter().filter(|(attempt, _)| !known.contains(attempt)) {
            self.send_start(key, &id);
        }
    }

    fn heartbeat(&mut self, worker: WorkerId, seq: u64, now: Ms) {
        match self.workers.get(&worker) {
            Some(known) if seq <= known.seq => return, // a repeated or overtaken message proves nothing new
            Some(known) => {
                let connected = known.connected;
                self.hear(&worker, seq, now);
                if connected {
                    return;
                }
            }
            None => {}
        }
        // Alive, but this core does not know its capacity or what it runs: typical right after a takeover.
        self.out.effects.push(Effect::Reconnect { worker });
    }

    fn hear(&mut self, id: &str, seq: u64, now: Ms) {
        let deadline = now + self.config.lease_ms;
        let Some(worker) = self.workers.get_mut(id) else { return };
        self.timers.remove(&(worker.deadline, Timer::Worker(id.to_owned())));
        worker.seq = seq;
        worker.deadline = deadline;
        self.out.effects.push(Effect::Heard { worker: id.to_owned(), seq });
        self.timers.insert((deadline, Timer::Worker(id.to_owned())));
    }

    fn worker_gone(&mut self, id: &str, now: Ms) {
        self.with_worker(id, |worker| worker.connected = false);
        let Some(worker) = self.workers.get(id) else { return };
        self.timers.remove(&(worker.deadline, Timer::Worker(id.to_owned())));
        for key in worker.running.values().copied().collect::<Vec<_>>() {
            self.lose(key, now);
        }
        self.workers.remove(id);
    }

    fn run_timers(&mut self, now: Ms) {
        for _ in 0..MAX_TIMERS_PER_EVENT {
            let Some((at, timer)) = self.timers.first().cloned() else { return };
            if at > now {
                return;
            }
            self.timers.pop_first();
            match timer {
                Timer::Task(key) => self.update(key, |row| {
                    row.state = TaskState::Ready;
                    row.ready_at = Some(now);
                    row.wake_at = None;
                }),
                Timer::Dag(dag_id) => self.create_due_run(&dag_id, now),
                Timer::Worker(id) => self.worker_gone(&id, now),
            }
        }
    }

    fn issue(&mut self) -> Option<i64> {
        self.issued = self.issued.checked_add(1)?;
        Some((self.epoch << 32) | i64::from(self.issued))
    }
}

impl TaskRow {
    fn new(key: TaskKey) -> Self {
        Self {
            key,
            state: TaskState::Waiting,
            try_number: 1,
            losses: 0,
            attempt: None,
            worker: None,
            accepted: None,
            ready_at: None,
            started_at: None,
            try_started_at: None,
            reschedules: 0,
            wake_at: None,
            finished_at: None,
            length: None,
        }
    }
}

impl Worker {
    fn silent(group: String, deadline: Ms) -> Self {
        Self { group, capacity: 0, connected: false, seq: 0, deadline, running: BTreeMap::new() }
    }
}

impl Run {
    fn new(row: RunRow, dag: Arc<Dag>) -> Self {
        Self { row, dag, tasks: BTreeMap::new(), unfinished: 0, busy: 0, running: 0, lanes: BTreeMap::new() }
    }

    fn rows(&self, task: u16) -> impl Iterator<Item = &TaskRow> {
        self.tasks.range((task, -1)..=(task, i32::MAX)).map(|(_, row)| row)
    }

    // ponytail: counts all upstream instances each time one finishes, so a fan-in of n costs n^2 in total.
    // Keep running counts per task if runs with thousands of mapped instances become slow.
    fn count(&self, upstream: &[u16]) -> Upstream {
        let mut up = Upstream::default();
        for &task in upstream {
            let setup = usize::from(self.dag.task(task).setup);
            for row in self.rows(task).filter(|row| row.state != TaskState::Expanded) {
                up.total += 1;
                up.setups += setup;
                match row.state {
                    TaskState::Success => {
                        up.success += 1;
                        up.setups_success += setup;
                    }
                    TaskState::Skipped => {
                        up.skipped += 1;
                        up.setups_skipped += setup;
                    }
                    TaskState::Failed => up.failed += 1,
                    TaskState::UpstreamFailed => up.upstream_failed += 1,
                    _ => {}
                }
            }
        }
        up
    }

    fn verdict(&self, task: u16) -> Verdict {
        let at = usize::from(task);
        let spec = self.dag.task(task);
        let direct = spec.trigger_rule.decide(self.count(&self.dag.after[at]));
        if spec.teardown {
            let scope = self.count(&self.dag.scope[at]);
            let done = scope.success + scope.skipped + scope.failed + scope.upstream_failed == scope.total;
            return if direct == Verdict::Run && !done { Verdict::Wait } else { direct };
        }
        let setups = self.count(&self.dag.setups[at]);
        if setups.failed + setups.upstream_failed > 0 {
            Verdict::UpstreamFailed
        } else if setups.skipped > 0 {
            Verdict::Skip
        } else if direct == Verdict::Run && setups.success < setups.total {
            Verdict::Wait
        } else {
            direct
        }
    }

    /// None for an ordinary task. For a mapped one its instance count, or None when that cannot be known. Like
    /// Airflow, this does not wait for a source that is not finished: a trigger rule that fires before then fails.
    fn instances(&self, task: u16) -> Option<Option<u32>> {
        let lengths = self.dag.lengths[usize::from(task)].as_ref()?;
        let length = |source: &Result<u32, u16>| match *source {
            Ok(literal) => Some(literal),
            Err(task) if self.dag.lengths[usize::from(task)].is_some() => {
                // Before expansion the only row is the unfinished placeholder.
                if self.rows(task).any(|row| !row.state.is_final()) {
                    return None;
                }
                u32::try_from(self.rows(task).filter(|row| row.state == TaskState::Success).count()).ok()
            }
            Err(task) => self.tasks.get(&(task, -1))?.length,
        };
        Some(lengths.iter().try_fold(1u32, |product, source| product.checked_mul(length(source)?)))
    }
}

type Queues = BTreeMap<(String, String), BTreeSet<Place>>;

fn unqueue(queues: &mut Queues, queue: (String, String), place: &Place) {
    if let Some(places) = queues.get_mut(&queue) {
        places.remove(place);
        if places.is_empty() {
            queues.remove(&queue);
        }
    }
}

fn first_run(dag: &Dag, now: Ms) -> Option<Ms> {
    let schedule = dag.graph.schedule.as_ref()?;
    let mut first = first_after(schedule, dag.graph.start_ms.unwrap_or(now))?;
    if !dag.graph.catchup {
        first = first.max(schedule.at_or_before(now).unwrap_or(first));
    }
    Some(first).filter(|&at| before_end(dag, at))
}

/// The first run whose interval begins at or after `start`.
fn first_after(schedule: &Schedule, start: Ms) -> Option<Ms> {
    let first = schedule.after(start - 1)?;
    if schedule.slot(first).logical < start { schedule.after(first) } else { Some(first) }
}

fn before_end(dag: &Dag, at: Ms) -> bool {
    dag.graph.end_ms.is_none_or(|end| at <= end)
}

fn retry_delay(task: &crate::graph::Task, try_number: u32) -> i64 {
    let factor = task.retry_backoff.max(1.0).powi(i32::try_from(try_number - 1).unwrap_or(i32::MAX));
    let delay = (task.retry_delay_ms as f64 * factor).min(task.max_retry_delay_ms.unwrap_or(24 * 3_600_000) as f64);
    delay as i64
}

/// As Airflow writes it in run ids: `2026-01-01T00:00:00+00:00`, with microseconds only if there are any.
fn iso(at: Ms) -> String {
    let whole = Timestamp::from_second(at.div_euclid(1000)).map(|at| at.to_string()).unwrap_or_default();
    let fraction = match at.rem_euclid(1000) {
        0 => String::new(),
        ms => format!(".{ms:03}000"),
    };
    format!("{}{fraction}+00:00", whole.trim_end_matches('Z'))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const T0: Ms = 1_767_225_600_000;

    /// Tasks `a` and `b` after it, pool `p` with room, and a worker with room.
    fn core() -> Core {
        let task = |id: &str, after: &[&str]| {
            json!({"id": id, "after": after, "pool": "p", "pool_slots": 1, "priority": 1, "retries": 0,
                   "retry_delay_ms": 0, "retry_backoff": 1.0, "max_retry_delay_ms": null})
        };
        let graph = json!({"format": 1, "dag_id": "d", "file": "d.py", "worker_group": "default", "schedule": null,
                           "catchup": false, "start_ms": T0, "end_ms": null, "max_active_runs": 16,
                           "max_active_tasks": 16, "tasks": [task("a", &[]), task("b", &["a"])]});
        let dag = Dag::new(serde_json::from_value(graph).unwrap(), "1".into()).unwrap();
        let mut core = Core::restore(2, Config::default(), Rows::default(), T0).unwrap();
        core.handle(Event::PutPool(PoolRow { name: "p".into(), slots: 100 }), T0);
        core.handle(Event::PutDag(Arc::new(dag)), T0);
        core
    }

    fn trigger(core: &mut Core) -> Output {
        let event = Event::Trigger { dag_id: "d".into(), run_key: "one".into(), logical_at: None, conf: json!({}) };
        core.handle(event, T0)
    }

    fn worker_up(core: &mut Core) -> Output {
        let up = Event::WorkerUp { worker: "w".into(), group: "default".into(), capacity: 100, seq: 1, known: vec![] };
        core.handle(up, T0)
    }

    #[test]
    fn an_epoch_never_issues_an_id_of_the_next_one() {
        let mut core = core();
        worker_up(&mut core);
        core.issued = u32::MAX - 1;
        let output = trigger(&mut core);
        let ids = output.changes.iter().flat_map(|change| match change {
            Change::Run(row) => vec![row.id],
            Change::Task(row) => [row.key.run].into_iter().chain(row.attempt).collect(),
            _ => vec![],
        });
        for id in ids {
            assert_eq!(id >> 32, 2, "id {id:#x} belongs to another epoch");
        }
        assert!(core.ids_left().is_err(), "the server must give up the lease");
        assert!(!output.effects.iter().any(|effect| matches!(effect, Effect::Start { .. })), "{:?}", output.effects);
    }

    #[test]
    #[expect(clippy::disallowed_methods, reason = "a regression must fail the test, not hang the suite")]
    fn dispatch_ends_even_if_a_queue_holds_a_place_that_no_ready_row_has() {
        let mut core = core();
        trigger(&mut core);
        let run = *core.runs.keys().next().unwrap();
        // b is Waiting, so nothing ever removes this place: the indexes disagree with the rows.
        let stale = (Reverse(1), 0, TaskKey { run, task: 1, map: -1 });
        core.queues.entry(("p".into(), "default".into())).or_default().insert(stale);
        let (done, finished) = std::sync::mpsc::channel();
        std::thread::spawn(move || done.send(worker_up(&mut core)));
        let output = finished.recv_timeout(std::time::Duration::from_secs(10)).expect("dispatch returned");
        let b = |effect: &&Effect| matches!(effect, Effect::Start { start, .. } if start.key.task == 1);
        assert!(!output.effects.iter().any(|effect| b(&effect)), "a waiting task was started: {:?}", output.effects);
    }
}
